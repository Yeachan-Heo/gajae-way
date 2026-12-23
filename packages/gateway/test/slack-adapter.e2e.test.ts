import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { SlackWebApi } from "../../adapter-slack/src/api";
import { settleSlackDelivery } from "../../adapter-slack/src/main";
import { slackMessageId, slackMessageOrigin } from "../../adapter-slack/src/origin";
import { liveGateway, stopLiveGatewaysAfterEach } from "../../adapter-slack/test/live-gateways";
import type { GatewayConfig } from "../src/config";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromResponder } from "./session-port.fake";

stopLiveGatewaysAfterEach();

/**
 * End to end through the real gateway: the Slack adapter's own reconnecting
 * client speaks the SDK socket, the persona answers through a scripted session
 * port, and the reply comes back out through `settleSlackDelivery` against a
 * recording Slack Web API. Nothing here is mocked at the gateway boundary, so a
 * platform that the gateway silently refuses (the pre-slack `discord|telegram`
 * guards) or a delivery the adapter cannot settle shows up as a missing row.
 */

let directory = "";
let server: GatewayServer | undefined;
afterEach(async () => {
	await server?.stop();
	server = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

async function settle(): Promise<void> {
	for (let attempt = 0; attempt < 60; attempt++) await Bun.sleep(5);
}

/** Records every Slack Web API call the delivery path makes; never talks to Slack. */
function fakeSlackApi(): {
	readonly api: Pick<SlackWebApi, "postMessage" | "addReaction" | "removeReaction">;
	readonly posts: Array<{ channel: string; text: string; threadTs?: string }>;
	readonly reactions: Array<{ channel: string; ts: string; name: string }>;
} {
	const posts: Array<{ channel: string; text: string; threadTs?: string }> = [];
	const reactions: Array<{ channel: string; ts: string; name: string }> = [];
	let nextPostTs = 0;
	return {
		posts,
		reactions,
		api: {
			async postMessage(channel, text, threadTs) {
				posts.push({ channel, text, ...(threadTs === undefined ? {} : { threadTs }) });
				// Slack timestamps always carry a fractional second; Date.now()/1000 drops
				// the decimal point on whole seconds and slackMessageId rejects that id.
				return { ts: `${Math.floor(Date.now() / 1000)}.${String(++nextPostTs).padStart(6, "0")}`, channel };
			},
			async addReaction(channel, ts, name) {
				reactions.push({ channel, ts, name });
			},
			async removeReaction(_channel, _ts, _name) {
				// Mock remove - in a real implementation would track removals
			},
		},
	};
}

async function gateway(
	respond: (text: string) => string | Promise<string>,
	engagement: "open" | "mention-open" = "open",
): Promise<{
	readonly config: GatewayConfig;
	readonly database: Store;
	readonly turns: string[];
}> {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-slack-e2e-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "slack:C1": { engagement } },
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromResponder({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_sessionId, text) => {
			turns.push(text);
			return respond(text);
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	return { config, database, turns };
}

const CHANNEL_ORIGIN = slackMessageOrigin({ channel: "C1", user: "U1", ts: "1726543210.000100" });

test("a fake Slack post stays a valid message id at a whole-second clock", async () => {
	const originalNow = Date.now;
	Date.now = () => 1_726_543_210_000;
	try {
		const slack = fakeSlackApi();
		const first = await slack.api.postMessage("C1", "one");
		const second = await slack.api.postMessage("C1", "two");
		expect(first.ts).toMatch(/^1726543210\.\d+$/);
		expect(second.ts).not.toBe(first.ts);
		expect(slackMessageId(first.channel, first.ts)).toBe(`C1:${first.ts}`);
	} finally {
		Date.now = originalNow;
	}
});

test("a Slack channel message becomes a turn and its reply is posted as mrkdwn and confirmed", async () => {
	const { config, database, turns } = await gateway(() => "**done** — see [the doc](https://x.test/d) & more");
	const slack = fakeSlackApi();
	const adapter = liveGateway(config.socketPath, slack.api);
	await adapter.connect();
	const result = await adapter.requestInbound(
		slackMessageId("C1", "1726543210.000100"),
		CHANNEL_ORIGIN,
		"please take a look at this",
		{ mentioned: true, group: true, authorId: "U1", authorName: "Boss" },
		"2026-09-17T00:00:10.000Z",
	);
	expect(result?.engaged).toBe(true);
	await settle();
	expect(turns).toHaveLength(1);
	// The persona's Markdown reached Slack as mrkdwn, at the top level of the channel.
	// A channel mention is answered in a thread rooted at the message that triggered it.
	expect(slack.posts).toEqual([
		{ channel: "C1", text: "*done* — see <https://x.test/d|the doc> &amp; more", threadTs: "1726543210.000100" },
	]);
	const rows = database.outbox.rows();
	expect(rows).toHaveLength(1);
	expect(rows[0]?.origin_key).toBe("slack/channel/C1");
	expect(rows[0]?.state).toBe("confirmed");
});

test("a [REACT:👍] reply reacts by Slack emoji name and settles the same ledger row", async () => {
	const { config, database } = await gateway(() => "[REACT:👍]");
	const slack = fakeSlackApi();
	const adapter = liveGateway(config.socketPath, slack.api);
	await adapter.connect();
	await adapter.requestInbound(slackMessageId("C1", "1726543210.000200"), CHANNEL_ORIGIN, "ㅇㅋ?", {
		mentioned: true,
		group: true,
		authorId: "U1",
	});
	await settle();
	expect(slack.posts).toEqual([]);
	expect(slack.reactions).toEqual([{ channel: "C1", ts: "1726543210.000200", name: "+1" }]);
	const rows = database.outbox.rows();
	expect(rows).toHaveLength(1);
	expect(rows[0]?.state).toBe("confirmed");
	expect(JSON.parse(rows[0]?.payload_json ?? "{}").reaction.emojiName).toBe("thumbsup");
});

test("a human's thread reply is its own session and the answer stays in that thread", async () => {
	const { config, database, turns } = await gateway((text) => (text.includes("thread") ? "in thread" : "root answer"));
	const slack = fakeSlackApi();
	const adapter = liveGateway(config.socketPath, slack.api);
	await adapter.connect();
	await adapter.requestInbound(slackMessageId("C1", "1726543210.000300"), CHANNEL_ORIGIN, "top question", {
		mentioned: true,
		group: true,
		authorId: "U1",
	});
	const threadOrigin = slackMessageOrigin({
		channel: "C1",
		user: "U1",
		ts: "1726543210.000400",
		thread_ts: "1726543210.000300",
	});
	expect(threadOrigin).toEqual({
		platform: "slack",
		kind: "thread",
		conversationId: "C1:1726543210.000300",
		parentId: "C1",
	});
	await adapter.requestInbound(slackMessageId("C1", "1726543210.000400"), threadOrigin, "thread question", {
		mentioned: true,
		group: true,
		authorId: "U1",
	});
	await settle();
	expect(turns).toHaveLength(2);
	// Two origins, two sessions: the thread does not share the channel's head.
	const sessions = database.bindings
		.sessionPage({ limit: 500, offset: 0 })
		.rows.map((row) => JSON.parse(row.origin_ref_json ?? "{}").conversationId);
	expect(sessions.sort()).toEqual(["C1", "C1:1726543210.000300"]);
	// Different origins run concurrently, so the two replies may land in either
	// order. Both live in thread 000300: the channel turn opens it under the
	// triggering message, the thread turn continues it.
	expect(slack.posts.sort((a, b) => a.text.localeCompare(b.text))).toEqual([
		{ channel: "C1", text: "in thread", threadTs: "1726543210.000300" },
		{ channel: "C1", text: "root answer", threadTs: "1726543210.000300" },
	]);
	expect(database.outbox.rows().map((row) => row.state)).toEqual(["confirmed", "confirmed"]);
});

test("a delivery the adapter cannot settle is a failed ledger row, not a silent drop", async () => {
	const { config, database } = await gateway(() => "[REACT:🦞]");
	const slack = fakeSlackApi();
	// The gateway hands the adapter a reaction whose target is not a channel:ts id;
	// the adapter must refuse it definitively rather than guess a channel.
	const failing: Pick<SlackWebApi, "postMessage" | "addReaction" | "removeReaction"> = {
		postMessage: slack.api.postMessage,
		addReaction: async () => {
			throw new TypeError("fetch failed");
		},
		removeReaction: slack.api.removeReaction,
	};
	const adapter = liveGateway(config.socketPath, failing);
	await adapter.connect();
	await adapter.requestInbound(slackMessageId("C1", "1726543210.000500"), CHANNEL_ORIGIN, "x", {
		mentioned: true,
		group: true,
		authorId: "U1",
	});
	await settle();
	const rows = database.outbox.rows();
	expect(rows).toHaveLength(1);
	// A transport error is ambiguous: the row is retained for redelivery, never confirmed.
	expect(rows[0]?.state).not.toBe("confirmed");
	// And the direct settlement path reports the same thing for a malformed target.
	const requests: Array<{ verb: string; params: unknown }> = [];
	await settleSlackDelivery(
		{
			async request<T>(verb: string, params?: unknown): Promise<T> {
				requests.push({ verb, params });
				return undefined as T;
			},
		},
		slack.api,
		{
			turnId: "t",
			origin: CHANNEL_ORIGIN,
			role: "assistant",
			text: "🦞",
			final: true,
			deliveryId: "d-malformed",
			reaction: { targetMessageId: "not-a-slack-id", emoji: "🦞", emojiName: "lobster" },
		},
	);
	expect(slack.reactions).toEqual([]);
	expect(requests).toEqual([
		{
			verb: "delivery.fail",
			params: { deliveryId: "d-malformed", reason: expect.stringContaining("malformed"), ambiguous: false },
		},
	]);
});

test("a delivery pending in the ledger before the adapter connects is replayed and settled, not dropped", async () => {
	// ARCH-08: the gateway writes `negotiated` and the pending replay in one burst,
	// which the SDK dispatches before `connectSocket` resolves - before the adapter
	// could subscribe. The SDK now holds pre-subscription events for the first
	// subscriber, so the row is settled instead of stranded until the next reconnect.
	const { config, database } = await gateway(() => "answer");
	// Seed an undelivered Slack row with nobody connected to settle it.
	const seedApi = fakeSlackApi();
	const seedAdapter = liveGateway(config.socketPath, {
		postMessage: async () => {
			throw new TypeError("link died mid-post");
		},
		addReaction: seedApi.api.addReaction,
		removeReaction: seedApi.api.removeReaction,
	});
	await seedAdapter.connect();
	await seedAdapter.requestInbound(slackMessageId("C1", "1726543210.000600"), CHANNEL_ORIGIN, "hello?", {
		mentioned: true,
		group: true,
		authorId: "U1",
	});
	await settle();
	expect(database.outbox.rows().map((row) => row.state)).not.toEqual(["confirmed"]);
	// A fresh adapter connects; the replay arrives with negotiation.
	const slack = fakeSlackApi();
	const adapter = liveGateway(config.socketPath, slack.api);
	await adapter.connect();
	await settle();
	expect(slack.posts).toEqual([
		{ channel: "C1", text: "[recovered - may be a duplicate] answer", threadTs: "1726543210.000600" },
	]);
	expect(database.outbox.rows().map((row) => row.state)).toEqual(["confirmed"]);
});

test("a plain answer to a threaded DM stays in that DM thread without a [REPLY] token", async () => {
	// ARCH-05: a threaded DM keeps its DM session identity, so the thread root only
	// survives in engagement.replyTo. The gateway uses it as the default reply target.
	const { config, database } = await gateway(() => "in your thread");
	const slack = fakeSlackApi();
	const adapter = liveGateway(config.socketPath, slack.api);
	await adapter.connect();
	const dm = slackMessageOrigin({ channel: "D1", channel_type: "im", user: "U1", ts: "1726543210.000700" });
	expect(dm.kind).toBe("dm");
	await adapter.requestInbound(slackMessageId("D1", "1726543210.000700"), dm, "question in a thread", {
		mentioned: true,
		group: false,
		authorId: "U1",
		trust: "member",
		replyTo: { messageId: slackMessageId("D1", "1726543200.000001"), authorId: "UBOT", fromSelf: true },
	});
	await settle();
	expect(slack.posts).toEqual([{ channel: "D1", text: "in your thread", threadTs: "1726543200.000001" }]);
	expect(database.outbox.rows().map((row) => row.state)).toEqual(["confirmed"]);
});

test("an edited channel message is answered in the ORIGINAL message's thread, never at a synthetic edit id", async () => {
	// G4-THREAD-EDIT: chat.edit rows carry a synthetic `edit:…` id that passes the
	// generic platform-id regex but is not a Slack channel:ts. The default thread
	// root must be the original message the edit points at.
	const { config, database } = await gateway(() => "answer to the edit");
	const slack = fakeSlackApi();
	const adapter = liveGateway(config.socketPath, slack.api);
	await adapter.connect();
	await adapter.requestInbound(slackMessageId("C1", "1726543210.000800"), CHANNEL_ORIGIN, "first draft", {
		mentioned: true,
		group: true,
		authorId: "U1",
	});
	await settle();
	slack.posts.length = 0;
	adapter.sendEdit(slackMessageId("C1", "1726543210.000800"), CHANNEL_ORIGIN, "edited draft", {
		mentioned: true,
		group: true,
		authorId: "U1",
	});
	await settle();
	expect(slack.posts).toEqual([{ channel: "C1", text: "answer to the edit", threadTs: "1726543210.000800" }]);
	expect(database.outbox.rows().every((row) => row.state === "confirmed")).toBe(true);
});

test("a mention steered into a busy turn still opens its thread for unmentioned follow-ups", async () => {
	// Live, 2026-10-03: a mention that lands while the persona is still answering
	// is folded into that turn as a steer, not a trigger. Thread follow-up only
	// counted triggers, so the user's first reply in their own thread was refused.
	let release!: () => void;
	const busy = new Promise<void>((resolve) => {
		release = resolve;
	});
	let calls = 0;
	const { config, turns } = await gateway(async () => {
		calls += 1;
		if (calls === 1) await busy;
		return `answer ${calls}`;
	}, "mention-open");
	const slack = fakeSlackApi();
	const adapter = liveGateway(config.socketPath, slack.api);
	await adapter.connect();
	const earlier = "1726543210.000900";
	await adapter.requestInbound(
		slackMessageId("C1", earlier),
		slackMessageOrigin({ channel: "C1", user: "U2", ts: earlier }),
		"earlier question",
		{ mentioned: true, group: true, authorId: "U2" },
	);
	await settle();
	const root = "1726543210.001000";
	const steered = await adapter.requestInbound(
		slackMessageId("C1", root),
		slackMessageOrigin({ channel: "C1", user: "U1", ts: root }),
		"my question",
		{ mentioned: true, group: true, authorId: "U1" },
	);
	expect(steered?.engaged).toBe(true);
	// An unaddressed line during the same busy turn must not open its thread.
	const chatter = "1726543210.001100";
	await adapter.requestInbound(
		slackMessageId("C1", chatter),
		slackMessageOrigin({ channel: "C1", user: "U3", ts: chatter }),
		"unrelated chatter",
		{ mentioned: false, group: true, authorId: "U3" },
	);
	await settle();
	release();
	await settle();
	expect(turns).toHaveLength(1);
	const followUp = await adapter.requestInbound(
		slackMessageId("C1", "1726543210.001200"),
		slackMessageOrigin({ channel: "C1", user: "U1", ts: "1726543210.001200", thread_ts: root }),
		"follow-up without a mention",
		{ mentioned: false, group: true, authorId: "U1" },
	);
	expect(followUp?.engaged).toBe(true);
	const ignored = await adapter.requestInbound(
		slackMessageId("C1", "1726543210.001300"),
		slackMessageOrigin({ channel: "C1", user: "U3", ts: "1726543210.001300", thread_ts: chatter }),
		"reply under chatter",
		{ mentioned: false, group: true, authorId: "U3" },
	);
	expect(ignored?.engaged).toBe(false);
	await settle();
	expect(turns).toHaveLength(2);
	expect(slack.posts).toContainEqual({ channel: "C1", text: "answer 2", threadTs: root });
});
