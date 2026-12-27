import { afterEach, expect, test } from "bun:test";
import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { OriginRef } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { DeliveryService } from "../src/delivery/delivery";
import { MemoryClosureQueue } from "../src/memory/closure";
import { sealTerminalPlan } from "../src/orchestrator/persona-session";
import {
	deterministicPostMemoryIntentId,
	deterministicSummonMirrorDeliveryId,
	deterministicTerminalDeliveryId,
} from "../src/orchestrator/tail-runner";
import { isLegacyTerminalFallbackNotice } from "../src/server/localization";
import {
	type GatewayServer,
	type GatewayServerOptions,
	resolveSummonMirrorTarget,
	startUnixServer,
} from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

/**
 * Automatic thread-root summon mirror: a thread-root summon's finished answer
 * is copied once to its parent channel root (round scoring reads only the
 * root), through the ordinary cross-post ledger, so the agent never hand-writes
 * a `[POST:discord/channel/<parent>]` block for it. Opt-in, off by default.
 */

const PARENT = "chan-1";
const PARENT_KEY = "discord/channel/chan-1";
const OTHER = "chan-2";
const OTHER_KEY = "discord/channel/chan-2";
const SUMMON_AUTHOR = "summoner-1";
const OTHER_AUTHOR = "other-author";
// A Discord thread's id equals the starter (summon) message's id.
const THREAD_ID = "200000000000000001";
const FOLLOW_UP_ID = "200000000000000002";
const THREAD_KEY = `discord/thread/${THREAD_ID}/parent=${PARENT}`;

const channels: GatewayConfig["channels"] = { [PARENT]: { engagement: "open" } };

let directory = "";
let server: GatewayServer | undefined;
let database: Store | undefined;

afterEach(async () => {
	await server?.stop();
	server = undefined;
	database = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

async function connect(path: string) {
	const frames: any[] = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: path,
		socket: {
			data(_socket, data) {
				buffered += Buffer.from(data).toString();
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) if (line) frames.push(JSON.parse(line));
			},
		},
	});
	return { send: (value: unknown) => socket.write(`${JSON.stringify(value)}\n`), frames, close: () => socket.end() };
}

function gatewayConfig(
	mirrorChannels: GatewayConfig["threadSummonMirror"],
	channelPolicies: GatewayConfig["channels"] = channels,
): GatewayConfig {
	return {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		locale: "ko",
		channels: channelPolicies,
		...(mirrorChannels ? { threadSummonMirror: mirrorChannels } : {}),
	};
}

async function startGateway(
	port: ScriptedSessionPort,
	mirrorChannels?: GatewayConfig["threadSummonMirror"],
	channelPolicies?: GatewayConfig["channels"],
	extraOptions: Partial<Pick<GatewayServerOptions, "reconcileIntervalMs" | "deliverySweepIntervalMs">> = {},
) {
	if (!directory) directory = await mkdtemp(join(tmpdir(), "gajaeway-summon-mirror-"));
	const config = gatewayConfig(mirrorChannels, channelPolicies);
	database = await Store.open(config.dbPath);
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		onStop: () => database?.close(),
		...extraOptions,
	});
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } } });
	for (let attempt = 0; attempt < 60 && client.frames.length < 1; attempt++) await Bun.sleep(5);
	return client;
}

function sendThreadMessage(
	client: { send(value: unknown): void },
	requestId: string,
	messageId: string,
	text: string,
	authorId = SUMMON_AUTHOR,
	threadParentType: OriginRef["threadParentType"] = "text",
): void {
	client.send({
		v: "0.1",
		type: "request",
		id: requestId,
		verb: "chat.send",
		params: {
			origin: {
				platform: "discord",
				kind: "thread",
				conversationId: THREAD_ID,
				parentId: PARENT,
				threadParentType,
			},
			text,
			messageId,
			engagement: { mentioned: false, group: true, authorId },
		},
	});
}

function rows(originKey: string) {
	return database!.outbox.rows().filter((row) => row.origin_key === originKey);
}

function messages(client: { frames: any[] }): any[] {
	return client.frames.filter((frame: any) => frame.type === "event" && frame.event === "chat.message");
}

/** Non-reaction chat.message events actually broadcast to this client for the parent root. */
function parentSends(client: { frames: any[] }): any[] {
	return messages(client).filter((frame) => frame.payload.origin?.conversationId === PARENT && !frame.payload.reaction);
}

function seedHumanContext(messageId: string, originKey: string, body: string): void {
	database!.transaction((tx) =>
		database!.inbox.contextRecord(tx, {
			messageId,
			originKey,
			authorId: "human-1",
			authorName: "human",
			authorIsBot: false,
			body,
		}),
	);
}

async function confirmDelivery(
	client: { send(value: unknown): void; frames: any[] },
	requestId: string,
	deliveryId: string,
): Promise<void> {
	client.send({ v: "0.1", type: "request", id: requestId, verb: "delivery.confirm", params: { deliveryId } });
	await eventually(() => client.frames.some((frame) => frame.id === requestId), "delivery.confirm did not respond");
}

async function eventually(predicate: () => boolean, message: string, attempts = 400): Promise<void> {
	for (let attempt = 0; attempt < attempts; attempt++) {
		if (predicate()) return;
		await Bun.sleep(5);
	}
	expect(predicate(), message).toBe(true);
}

async function startSummonTurn(port: ScriptedSessionPort, client: Awaited<ReturnType<typeof startGateway>>) {
	sendThreadMessage(client, "summon", THREAD_ID, "무슨 일이야?");
	await eventually(() => port.sends.length >= 1, "summon turn was not sent");
	return port.sends.at(-1)!;
}

const mirrorConfig: GatewayConfig["threadSummonMirror"] = {
	channels: { [PARENT]: { summonerAuthorIds: [SUMMON_AUTHOR] } },
};

// --- Requirement 3: only the exact thread-root summon qualifies ---

test("resolveSummonMirrorTarget: thread-root summon with an allowlisted author and a configured parent resolves", () => {
	const origin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: THREAD_ID,
		parentId: PARENT,
		threadParentType: "text",
	};
	const config = { channels, threadSummonMirror: mirrorConfig } as GatewayConfig;
	expect(resolveSummonMirrorTarget(origin, THREAD_ID, SUMMON_AUTHOR, config)).toEqual({
		target: { platform: "discord", kind: "channel", conversationId: PARENT },
		key: PARENT_KEY,
	});
});

test("resolveSummonMirrorTarget: a follow-up turn in the same thread never resolves (trigger id != thread id)", () => {
	const origin: OriginRef = { platform: "discord", kind: "thread", conversationId: THREAD_ID, parentId: PARENT };
	const config = { channels, threadSummonMirror: mirrorConfig } as GatewayConfig;
	expect(resolveSummonMirrorTarget(origin, FOLLOW_UP_ID, SUMMON_AUTHOR, config)).toBeUndefined();
});

test("resolveSummonMirrorTarget: a non-thread origin never resolves", () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: PARENT };
	const config = { channels, threadSummonMirror: mirrorConfig } as GatewayConfig;
	expect(resolveSummonMirrorTarget(origin, PARENT, SUMMON_AUTHOR, config)).toBeUndefined();
});

// --- Requirement 4: opt-in config, off by default, scoped to configured channels/authors ---

test("resolveSummonMirrorTarget: unset threadSummonMirror config is off by default", () => {
	const origin: OriginRef = { platform: "discord", kind: "thread", conversationId: THREAD_ID, parentId: PARENT };
	const config = { channels } as GatewayConfig;
	expect(resolveSummonMirrorTarget(origin, THREAD_ID, SUMMON_AUTHOR, config)).toBeUndefined();
});

test("resolveSummonMirrorTarget: a summoner not on the parent's allowlist never resolves", () => {
	const origin: OriginRef = { platform: "discord", kind: "thread", conversationId: THREAD_ID, parentId: PARENT };
	const config = { channels, threadSummonMirror: mirrorConfig } as GatewayConfig;
	expect(resolveSummonMirrorTarget(origin, THREAD_ID, OTHER_AUTHOR, config)).toBeUndefined();
});

test("resolveSummonMirrorTarget: a parent configured for mirroring but not an allowed post channel never resolves", () => {
	const origin: OriginRef = { platform: "discord", kind: "thread", conversationId: THREAD_ID, parentId: PARENT };
	// No `channels` entry for the parent: the same allowed-channel gate an explicit [POST:] uses refuses it.
	const config = { threadSummonMirror: mirrorConfig } as GatewayConfig;
	expect(resolveSummonMirrorTarget(origin, THREAD_ID, SUMMON_AUTHOR, config)).toBeUndefined();
});

test("resolveSummonMirrorTarget: Discord forum/media parents are refused while text/announcement parents stay supported", () => {
	const origin: OriginRef = { platform: "discord", kind: "thread", conversationId: THREAD_ID, parentId: PARENT };
	const config = { channels, threadSummonMirror: mirrorConfig } as GatewayConfig;
	for (const parentType of ["forum", "media"] as const) {
		expect(
			resolveSummonMirrorTarget({ ...origin, threadParentType: parentType }, THREAD_ID, SUMMON_AUTHOR, config),
		).toBeUndefined();
	}
	// Persisted origins from before threadParentType existed (or adapters that
	// cannot determine the parent type) fail closed rather than risk a forum/media send.
	expect(resolveSummonMirrorTarget(origin, THREAD_ID, SUMMON_AUTHOR, config)).toBeUndefined();
	for (const parentType of ["text", "announcement"] as const) {
		expect(
			resolveSummonMirrorTarget({ ...origin, threadParentType: parentType }, THREAD_ID, SUMMON_AUTHOR, config),
		).toEqual({
			target: { platform: "discord", kind: "channel", conversationId: PARENT },
			key: PARENT_KEY,
		});
	}
});

test("resolveSummonMirrorTarget: platform-qualified mirror keys resolve for Slack and Discord", () => {
	const slackOrigin: OriginRef = {
		platform: "slack",
		kind: "thread",
		conversationId: "1700000000.000100",
		parentId: "C123",
	};
	const slackChannels: GatewayConfig["channels"] = { "slack:C123": { engagement: "open" } };
	const slackMirror: GatewayConfig["threadSummonMirror"] = {
		channels: { "slack:C123": { summonerAuthorIds: [SUMMON_AUTHOR] } },
	};
	const slackConfig = { channels: slackChannels, threadSummonMirror: slackMirror } as GatewayConfig;
	expect(resolveSummonMirrorTarget(slackOrigin, slackOrigin.conversationId, SUMMON_AUTHOR, slackConfig)).toEqual({
		target: { platform: "slack", kind: "channel", conversationId: "C123" },
		key: "slack/channel/C123",
	});

	const discordOrigin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: THREAD_ID,
		parentId: PARENT,
		threadParentType: "text",
	};
	const discordChannels: GatewayConfig["channels"] = { [`discord:${PARENT}`]: { engagement: "open" } };
	const discordMirror: GatewayConfig["threadSummonMirror"] = {
		channels: { [`discord:${PARENT}`]: { summonerAuthorIds: [SUMMON_AUTHOR] } },
	};
	const discordConfig = { channels: discordChannels, threadSummonMirror: discordMirror } as GatewayConfig;
	expect(resolveSummonMirrorTarget(discordOrigin, THREAD_ID, SUMMON_AUTHOR, discordConfig)).toEqual({
		target: { platform: "discord", kind: "channel", conversationId: PARENT },
		key: PARENT_KEY,
	});
});

test("resolveSummonMirrorTarget: bare mirror keys fall back only on Discord", () => {
	const slackOrigin: OriginRef = {
		platform: "slack",
		kind: "thread",
		conversationId: "1700000000.000100",
		parentId: "C123",
	};
	const slackChannels: GatewayConfig["channels"] = { "slack:C123": { engagement: "open" } };
	const slackMirror: GatewayConfig["threadSummonMirror"] = {
		channels: { C123: { summonerAuthorIds: [SUMMON_AUTHOR] } },
	};
	const slackConfig = { channels: slackChannels, threadSummonMirror: slackMirror } as GatewayConfig;
	expect(
		resolveSummonMirrorTarget(slackOrigin, slackOrigin.conversationId, SUMMON_AUTHOR, slackConfig),
	).toBeUndefined();

	const discordOrigin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: THREAD_ID,
		parentId: PARENT,
		threadParentType: "text",
	};
	const discordConfig = {
		channels,
		threadSummonMirror: mirrorConfig,
	} as GatewayConfig;
	expect(resolveSummonMirrorTarget(discordOrigin, THREAD_ID, SUMMON_AUTHOR, discordConfig)).toEqual({
		target: { platform: "discord", kind: "channel", conversationId: PARENT },
		key: PARENT_KEY,
	});
});

test("resolveSummonMirrorTarget: platform-qualified mirror key wins over a bare Discord fallback", () => {
	const origin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: THREAD_ID,
		parentId: PARENT,
		threadParentType: "text",
	};
	const precedenceMirror: GatewayConfig["threadSummonMirror"] = {
		channels: {
			[`discord:${PARENT}`]: { summonerAuthorIds: [OTHER_AUTHOR] },
			[PARENT]: { summonerAuthorIds: [SUMMON_AUTHOR] },
		},
	};
	const config = { channels, threadSummonMirror: precedenceMirror } as GatewayConfig;
	expect(resolveSummonMirrorTarget(origin, THREAD_ID, SUMMON_AUTHOR, config)).toBeUndefined();
	expect(resolveSummonMirrorTarget(origin, THREAD_ID, OTHER_AUTHOR, config)).toEqual({
		target: { platform: "discord", kind: "channel", conversationId: PARENT },
		key: PARENT_KEY,
	});
});

// --- End to end: the mirror actually ships, once, through the ordinary ledger ---

for (const parentType of ["forum", "media"] as const) {
	test(`a Discord ${parentType} parent is rejected before any mirror delivery is enqueued`, async () => {
		const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
		const client = await startGateway(port, mirrorConfig);
		sendThreadMessage(client, `${parentType}-summon`, THREAD_ID, "무슨 일이야?", SUMMON_AUTHOR, parentType);
		await eventually(() => port.sends.length >= 1, "summon turn was not sent");
		const send = port.sends.at(-1)!;
		port.complete(send.opRef, "부모가 스레드 전용이라 미러링되지 않는 답변");
		await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
		expect(rows(PARENT_KEY)).toHaveLength(0);
		expect(parentSends(client)).toHaveLength(0);
	});
}

test("a thread-root summon's finished answer is mirrored to the parent channel root, control tokens stripped", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	port.complete(send.opRef, "[REACT:eyes] 라운드 답변입니다.");
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
	expect(rows(PARENT_KEY)).toHaveLength(1);
	const mirrored = rows(PARENT_KEY)[0]!;
	expect(mirrored.delivery_id).toBe(deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY));
	expect(JSON.parse(mirrored.payload_json).text).toBe("라운드 답변입니다.");
	// Recorded as the persona's own words in the parent, same as an explicit [POST:].
	expect(database!.transaction((tx) => database!.inbox.contextWindow(tx, PARENT_KEY, "next")).rows).toHaveLength(1);
});

test("mirroring is off without threadSummonMirror configured, even for an otherwise-qualifying summon", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startSummonTurn(port, client);
	port.complete(send.opRef, "답변입니다.");
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
	expect(rows(PARENT_KEY)).toHaveLength(0);
});

test("a follow-up turn in the same thread is never mirrored", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	port.complete(send.opRef, "첫 답변.");
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
	expect(rows(PARENT_KEY)).toHaveLength(1);
	sendThreadMessage(client, "followup", FOLLOW_UP_ID, "그 다음엔 어떻게 됐어?");
	await eventually(() => port.sends.length >= 2, "follow-up turn was not sent");
	const followUp = port.sends.at(-1)!;
	port.complete(followUp.opRef, "후속 답변.");
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "follow-up turn never settled");
	// Still exactly the one mirror from the summon; the follow-up never attempted another.
	expect(rows(PARENT_KEY)).toHaveLength(1);
});

test("a [SILENT] thread-root summon answer is not mirrored", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	port.complete(send.opRef, "[SILENT]");
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
	expect(rows(PARENT_KEY)).toHaveLength(0);
});

test("a reaction-only summon answer is not mirrored", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	port.complete(send.opRef, "[REACT:eyes]");
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
	expect(rows(PARENT_KEY)).toHaveLength(0);
});

test("an unrecoverable-result fallback notice is delivered to the thread but not mirrored", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	// The durable first-miss timestamp bounds the recovery window, so seeding an
	// expired one lets the fallback notice settle on the first terminal reconcile.
	database!.core.metaSet(`terminal_text_miss:${send.opRef}`, String(Date.now() - 120_000));
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	port.completeWithoutAnswerFrame(send.opRef, "", { receiptState: "missing" });
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
	const threadTexts = rows(THREAD_KEY).map((row) => JSON.parse(row.payload_json).text as string);
	expect(threadTexts.some((text) => isLegacyTerminalFallbackNotice(text))).toBe(true);
	await Bun.sleep(50);
	expect(rows(PARENT_KEY)).toHaveLength(0);
	expect(parentSends(client)).toHaveLength(0);
});

test("an automatic mirror is not withheld when the parent destination locale differs from the thread answer", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port, mirrorConfig);
	// English trigger -> thread locale en; the parent has no human message, so
	// the configured default locale ko differs. No language guard applies (#1061).
	sendThreadMessage(client, "summon-en", THREAD_ID, "What is the status?", SUMMON_AUTHOR);
	await eventually(() => port.sends.length >= 1, "summon turn was not sent");
	const send = port.sends.at(-1)!;
	port.complete(send.opRef, "The status is ready.");
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
	const threadTexts = rows(THREAD_KEY).map((row) => JSON.parse(row.payload_json).text as string);
	expect(threadTexts).toContain("The status is ready.");
	expect(rows(PARENT_KEY)).toHaveLength(1);
	expect(JSON.parse(rows(PARENT_KEY)[0]!.payload_json).text).toBe("The status is ready.");
	await eventually(() => parentSends(client).length === 1, "mirror was not sent to the parent root");
});

test("an explicit post to the same parent suppresses the mirror regardless of language", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port, mirrorConfig);
	seedHumanContext("parent-human-1", PARENT_KEY, "Hello there.");
	sendThreadMessage(client, "summon-en", THREAD_ID, "Give me the status.", SUMMON_AUTHOR);
	await eventually(() => port.sends.length >= 1, "summon turn was not sent");
	const send = port.sends.at(-1)!;
	port.complete(send.opRef, `The local answer is ready.\n[BREAK]\n[POST:${PARENT_KEY}] 이것은 한국어 게시물입니다.`);
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
	const threadTexts = rows(THREAD_KEY).map((row) => JSON.parse(row.payload_json).text as string);
	expect(threadTexts).toContain("The local answer is ready.");
	expect(rows(PARENT_KEY)).toHaveLength(1);
	expect(JSON.parse(rows(PARENT_KEY)[0]!.payload_json).text).toBe("이것은 한국어 게시물입니다.");
	expect(parentSends(client)).toHaveLength(1);
});

test("a post to another destination is delivered there without contaminating the mirrored body", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port, mirrorConfig, { ...channels, [OTHER]: { engagement: "open" } });
	seedHumanContext("parent-human-1", PARENT_KEY, "Hello there.");
	sendThreadMessage(client, "summon-en", THREAD_ID, "Give me the status.", SUMMON_AUTHOR);
	await eventually(() => port.sends.length >= 1, "summon turn was not sent");
	const send = port.sends.at(-1)!;
	port.complete(send.opRef, `The local answer is ready.\n[BREAK]\n[POST:${OTHER_KEY}] これは日本語の投稿です。`);
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
	const threadTexts = rows(THREAD_KEY).map((row) => JSON.parse(row.payload_json).text as string);
	expect(threadTexts).toContain("The local answer is ready.");
	expect(rows(OTHER_KEY).map((row) => JSON.parse(row.payload_json).text)).toEqual(["これは日本語の投稿です。"]);
	expect(rows(PARENT_KEY)).toHaveLength(1);
	expect(JSON.parse(rows(PARENT_KEY)[0]!.payload_json).text).toBe("The local answer is ready.");
});

test("upgrade recovery does not mirror a persisted legacy language-withheld notice", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	const dbPath = join(directory, "gateway.db");
	await server!.stop();
	server = undefined;
	database = undefined;
	const localId = deterministicTerminalDeliveryId(THREAD_KEY, THREAD_ID, 0);
	const legacyNotice =
		"[Language guard] A reply was withheld because it was not written in the conversation language. Please ask again if you still need it.";
	const seeded = await Store.open(dbPath);
	try {
		seeded.transaction((tx) => {
			seeded.inbox.claimTerminal(tx, send.opRef, 0, localId);
			seeded.outbox.create(tx, {
				deliveryId: localId,
				turnId: send.opRef,
				originKey: THREAD_KEY,
				payloadJson: JSON.stringify({ text: legacyNotice }),
			});
			seeded.outbox.confirm(tx, localId);
			sealTerminalPlan(seeded, send.opRef);
			seeded.core
				.groupDb("inbox")
				.prepare("UPDATE inbound_messages SET received_at = ? WHERE turn_op_ref = ? AND turn_role = 'trigger'")
				.run(tx, new Date(Date.now() - 20 * 60_000).toISOString(), send.opRef);
		});
	} finally {
		seeded.close();
	}
	port.forgetOperation(send.opRef);
	port.bind = bind;
	port.resume = resume;
	const restartedClient = await startGateway(port, mirrorConfig, undefined, {
		reconcileIntervalMs: 20,
		deliverySweepIntervalMs: 20,
	});
	await eventually(
		() => database!.inbox.turnRow(send.opRef)?.state === "done",
		"stale reconciliation did not complete the legacy plan",
		2_000,
	);
	expect(rows(PARENT_KEY)).toHaveLength(0);
	expect(parentSends(restartedClient)).toHaveLength(0);
}, 20_000);

// --- Requirement 2: an explicit [POST:]/[SEND:] to the same parent is never mirrored again ---

test("an answer that already [POST:]s to the parent root is not mirrored a second time", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	port.complete(send.opRef, `[POST:${PARENT_KEY}] 직접 올린 보고`);
	await eventually(() => rows(PARENT_KEY).length >= 1, "explicit post was not sent");
	await Bun.sleep(50);
	expect(rows(PARENT_KEY)).toHaveLength(1);
	expect(JSON.parse(rows(PARENT_KEY)[0]!.payload_json).text).toBe("직접 올린 보고");
});

// --- Requirement 1: durable idempotency per (summon thread, target root) ---

test("the summon-mirror delivery id is keyed ONLY on (thread, target root): identical for any trigger/part/text, so the ledger's ordinary idempotent create (INSERT OR IGNORE) keeps a regenerated or retried answer to exactly one row", async () => {
	const idA = deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY);
	const idB = deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY);
	expect(idA).toBe(idB);
	// Different thread or different target root must never collide with it.
	expect(deterministicSummonMirrorDeliveryId(`${THREAD_KEY}-other`, PARENT_KEY)).not.toBe(idA);
	expect(deterministicSummonMirrorDeliveryId(THREAD_KEY, "discord/channel/other-parent")).not.toBe(idA);
	const dir = await mkdtemp(join(tmpdir(), "gajaeway-summon-mirror-ledger-"));
	try {
		const store = await Store.open(join(dir, "gateway.db"));
		try {
			const created = store.transaction((tx) =>
				store.outbox.create(tx, {
					deliveryId: idA,
					turnId: "turn-1",
					originKey: PARENT_KEY,
					payloadJson: JSON.stringify({ text: "첫 번째 답변" }),
				}),
			);
			expect(created).toBe(true);
			// A later attempt (restart redelivery, a regenerated answer with different
			// text, or a follow-up turn that somehow re-resolved the same target) hits
			// the same id and is silently ignored: the ledger still holds exactly one
			// row, with the FIRST payload, never a second.
			const createdAgain = store.transaction((tx) =>
				store.outbox.create(tx, {
					deliveryId: idA,
					turnId: "turn-2-regenerated",
					originKey: PARENT_KEY,
					payloadJson: JSON.stringify({ text: "다른 재생성된 답변" }),
				}),
			);
			expect(createdAgain).toBe(false);
			const rowsForParent = store.outbox.rows().filter((row) => row.origin_key === PARENT_KEY);
			expect(rowsForParent).toHaveLength(1);
			expect(JSON.parse(rowsForParent[0]!.payload_json).text).toBe("첫 번째 답변");
		} finally {
			store.close();
		}
	} finally {
		await rm(dir, { recursive: true, force: true });
	}
});

test("preparePost commits the outbox row, context, and daily-capture intent atomically and a retry repairs a missing intent", async () => {
	const dir = await mkdtemp(join(tmpdir(), "gajaeway-summon-mirror-atomic-"));
	try {
		const store = await Store.open(join(dir, "gateway.db"));
		try {
			const delivery = new DeliveryService(store);
			const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: PARENT };
			const deliveryId = "gw-sm-atomic-post";
			const intentId = deterministicPostMemoryIntentId(deliveryId);
			const capture = {
				id: intentId,
				originRefJson: JSON.stringify(origin),
				userText: "posted here",
				replyText: "atomic mirror answer",
			};
			const first = delivery.preparePost("turn-1", origin, capture.replyText, deliveryId, "you (posted here)", capture);
			expect(first).toMatchObject({ created: true, memoryIntentId: intentId });
			expect(store.outbox.get(deliveryId)).toBeDefined();
			expect(store.inbox.contextRowByMessage(PARENT_KEY, `post/${deliveryId}`)?.body).toBe(capture.replyText);
			expect(store.memory.get(intentId)).toBeDefined();

			const retry = delivery.preparePost("turn-2", origin, capture.replyText, deliveryId, "you (posted here)", capture);
			expect(retry).toMatchObject({ created: false, memoryIntentId: intentId });
			expect(store.memory.rows().filter((row) => row.id === intentId)).toHaveLength(1);

			// Pre-fix crash window: the deterministic delivery row and its context
			// survived, but the memory intent was never created.
			const crashedId = "gw-sm-atomic-crashed";
			const crashedIntentId = deterministicPostMemoryIntentId(crashedId);
			store.transaction((tx) => {
				store.outbox.create(tx, {
					deliveryId: crashedId,
					turnId: "crashed-turn",
					originKey: PARENT_KEY,
					payloadJson: JSON.stringify({
						turnId: "crashed-turn",
						origin,
						role: "assistant",
						text: "recovered mirror answer",
						final: false,
						deliveryId: crashedId,
					}),
				});
				store.inbox.contextRecord(tx, {
					messageId: `post/${crashedId}`,
					originKey: PARENT_KEY,
					authorName: "you (posted here)",
					body: "recovered mirror answer",
				});
			});
			expect(store.memory.get(crashedIntentId)).toBeUndefined();
			const recovered = delivery.preparePost(
				"turn-3",
				origin,
				"recovered mirror answer",
				crashedId,
				"you (posted here)",
				{
					id: crashedIntentId,
					originRefJson: JSON.stringify(origin),
					userText: "posted here",
					replyText: "recovered mirror answer",
				},
			);
			expect(recovered).toMatchObject({ created: false, memoryIntentId: crashedIntentId });
			expect(store.memory.get(crashedIntentId)).toBeDefined();
			expect(store.outbox.rows().filter((row) => row.delivery_id === crashedId)).toHaveLength(1);
		} finally {
			store.close();
		}
	} finally {
		await rm(dir, { recursive: true, force: true });
	}
});

test("a pre-fix post delivery with only an outbox row recovers its daily capture from the persisted delivery text, not a regenerated retry body", async () => {
	const dir = await mkdtemp(join(tmpdir(), "gajaeway-summon-mirror-recover-capture-"));
	try {
		const store = await Store.open(join(dir, "gateway.db"));
		try {
			const delivery = new DeliveryService(store);
			const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: PARENT };
			const deliveryId = "gw-sm-recover-capture";
			const intentId = deterministicPostMemoryIntentId(deliveryId);
			const postedText = "실제로 게시된 첫 번째 답변";
			store.transaction((tx) => {
				store.outbox.create(tx, {
					deliveryId,
					turnId: "pre-fix-turn",
					originKey: PARENT_KEY,
					payloadJson: JSON.stringify({
						turnId: "pre-fix-turn",
						origin,
						role: "assistant",
						text: postedText,
						final: false,
						deliveryId,
					}),
				});
				store.inbox.contextRecord(tx, {
					messageId: `post/${deliveryId}`,
					originKey: PARENT_KEY,
					authorName: "you (posted here)",
					body: postedText,
				});
			});
			expect(store.memory.get(intentId)).toBeUndefined();

			const retryText = "재시도에서 다시 생성된 다른 답변";
			const recovered = delivery.preparePost("retry-turn", origin, retryText, deliveryId, "you (posted here)", {
				id: intentId,
				originRefJson: JSON.stringify(origin),
				userText: "posted here",
				replyText: retryText,
			});
			expect(recovered).toMatchObject({ created: false, memoryIntentId: intentId });

			const deliveryRows = store.outbox.rows().filter((row) => row.delivery_id === deliveryId);
			expect(deliveryRows).toHaveLength(1);
			expect(JSON.parse(deliveryRows[0]!.payload_json).text).toBe(postedText);
			expect(store.inbox.contextRowByMessage(PARENT_KEY, `post/${deliveryId}`)?.body).toBe(postedText);
			const intent = store.memory.get(intentId);
			expect(intent).toBeDefined();
			expect(JSON.parse(intent!.payload_json)).toMatchObject({
				kind: "daily_capture",
				originRefJson: JSON.stringify(origin),
				replyText: postedText,
			});

			delivery.preparePost("retry-turn-2", origin, "세 번째 답변", deliveryId, "you (posted here)", {
				id: intentId,
				originRefJson: JSON.stringify(origin),
				userText: "posted here",
				replyText: "세 번째 답변",
			});
			expect(store.memory.rows().filter((row) => row.id === intentId)).toHaveLength(1);

			const queue = new MemoryClosureQueue(store, dir);
			await queue.initialize();
			queue.enqueueExistingId(intentId);
			await queue.drain();
			expect(queue.failures).toBe(0);
			const memoryFiles = (await readdir(join(dir, "memory"), { recursive: true })).filter((name) =>
				name.endsWith(".md"),
			);
			const contents = await Promise.all(memoryFiles.map((name) => readFile(join(dir, "memory", name), "utf8")));
			const dailyEntries = contents.filter((content) => content.includes(`- intent-id: ${intentId}`));
			expect(dailyEntries).toHaveLength(1);
			expect(dailyEntries[0]).toContain(`- reply: ${postedText}`);
			expect(dailyEntries[0]).not.toContain(retryText);
		} finally {
			store.close();
		}
	} finally {
		await rm(dir, { recursive: true, force: true });
	}
}, 20_000);

test("a pending thread-root summon mirror delivers exactly once after a gateway restart, from a reopened database", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	// Mid-work speech streams before the gateway process is torn down: the mirror
	// must not have shipped yet (it is computed from the finished terminal answer).
	port.emitTool(send.sessionId);
	port.emitAssistant(send.sessionId, "재시작 전 중간 발화", "evt-mid-restart", send.opRef);
	await Bun.sleep(100);
	expect(rows(PARENT_KEY)).toHaveLength(0);
	// A real reopened database, not an in-memory flag: `directory` (and so
	// dbPath) is preserved across the stop/start below, so the second
	// `startGateway` call opens the exact same on-disk SQLite file the first
	// process wrote to, not a fresh or in-memory store.
	const dbPathBeforeRestart = join(directory, "gateway.db");
	// The process goes down before the turn's terminal answer is recorded as sent.
	await server!.stop();
	server = undefined;
	database = undefined;
	port.seedOperation(send.opRef, send.sessionId, "terminal_ok", "재시작 후 복구된 최종 답변");
	port.bind = bind;
	port.resume = resume;
	await startGateway(port, mirrorConfig);
	expect(join(directory, "gateway.db")).toBe(dbPathBeforeRestart);
	await eventually(
		() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0,
		"recovered summon turn never completed",
		2_000,
	);
	expect(rows(PARENT_KEY).map((row) => [row.delivery_id, JSON.parse(row.payload_json).text])).toEqual([
		[deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY), "재시작 후 복구된 최종 답변"],
	]);
	// Still exactly one row: recovery replaying the terminal answer collides on
	// the same deterministic (thread, target) id instead of creating a second.
	expect(rows(PARENT_KEY)).toHaveLength(1);
}, 20_000);

test("a mirror already sent and confirmed is never resent when the trigger's own completion record is lost before a restart: exactly one actual send to the parent root across both processes", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client1 = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client1);
	const finalText = "완료된 라운드 답변입니다.";
	port.complete(send.opRef, finalText);

	// (1) The mirror is ACTUALLY sent to the parent channel root over the real
	// adapter client connection (not just recorded as a DB row), and the adapter
	// confirms it, exactly as a real Discord send+ack round trip would.
	await eventually(() => parentSends(client1).length === 1, "mirror was not actually sent to the parent root");
	const mirrorEvent = parentSends(client1)[0]!;
	expect(mirrorEvent.payload.text).toBe(finalText);
	const deliveryId = mirrorEvent.payload.deliveryId as string;
	expect(deliveryId).toBe(deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY));
	await confirmDelivery(client1, "confirm-mirror", deliveryId);
	expect(database!.outbox.get(deliveryId)?.state).toBe("confirmed");
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");

	// (2) Simulate the exact crash window the reviewer asked for: the send (and
	// its confirm) survived to disk, but the trigger row's OWN completion record
	// did not. Reset ONLY the trigger row back to its pre-completion shape (the
	// same shape the existing restart test reaches naturally by never calling
	// complete()); the already-confirmed delivery row is untouched. On restart,
	// recovery sees a nonterminal trigger again and replays the identical
	// finished answer from scratch through the full terminal delivery path.
	const resetTrigger = database!.core
		.groupDb("inbox")
		.prepare(
			"UPDATE inbound_messages SET state = 'pending', turn_state = 'accepted', terminal_delivery_id = NULL WHERE message_id = ?",
		);
	database!.transaction((tx) => resetTrigger.run(tx, THREAD_ID));
	expect(database!.inbox.nonterminalTurns(THREAD_KEY)).toHaveLength(1);
	const dbPathBeforeRestart = join(directory, "gateway.db");
	await server!.stop();
	server = undefined;
	database = undefined;
	port.seedOperation(send.opRef, send.sessionId, "terminal_ok", finalText);
	port.bind = bind;
	port.resume = resume;
	const client2 = await startGateway(port, mirrorConfig);
	expect(join(directory, "gateway.db")).toBe(dbPathBeforeRestart);
	await eventually(
		() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0,
		"recovered summon turn never completed",
		2_000,
	);
	// Give any (incorrect) resend a moment to arrive before counting.
	await Bun.sleep(150);

	// (3) Exactly one actual outbound send to the parent root, counted across
	// BOTH client connections / BOTH gateway processes — never two, even though
	// the delivery ledger's own idempotent create is now exercised a second time
	// AND the startup redelivery sweep runs against this origin's other pending
	// (local, non-mirror) delivery.
	const totalParentSends = parentSends(client1).length + parentSends(client2).length;
	expect(totalParentSends).toBe(1);
	expect(rows(PARENT_KEY)).toHaveLength(1);
	expect(rows(PARENT_KEY)[0]?.delivery_id).toBe(deliveryId);
	expect(database!.outbox.get(deliveryId)?.state).toBe("confirmed");
}, 20_000);

test("a confirmed summon mirror survives confirmed-delivery pruning while its source trigger is still recoverable, and is not resent on recovery", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client1 = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client1);
	const finalText = "복구 전에 확인된 거울 답변";
	port.complete(send.opRef, finalText);
	await eventually(() => parentSends(client1).length === 1, "mirror was not actually sent to the parent root");
	const deliveryId = parentSends(client1)[0]!.payload.deliveryId as string;
	await confirmDelivery(client1, "confirm-mirror", deliveryId);
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");

	// Simulate a crash after the mirror was confirmed but before the trigger's
	// completion record landed; terminal_delivery_id (and its mirror link) survives.
	const resetTrigger = database!.core
		.groupDb("inbox")
		.prepare("UPDATE inbound_messages SET state = 'pending', turn_state = 'accepted' WHERE message_id = ?");
	database!.transaction((tx) => resetTrigger.run(tx, THREAD_ID));
	expect(database!.inbox.nonterminalTurns(THREAD_KEY)).toHaveLength(1);

	// A boot prune more than seven days later must keep the mirror receipt because
	// the source trigger is still active/recoverable.
	const later = Date.now() + 8 * 86_400_000;
	database!.transaction((tx) => database!.outbox.prune(tx, 7 * 86_400_000, later));
	expect(database!.outbox.get(deliveryId)?.state).toBe("confirmed");

	const dbPathBeforeRestart = join(directory, "gateway.db");
	await server!.stop();
	server = undefined;
	database = undefined;
	port.seedOperation(send.opRef, send.sessionId, "terminal_ok", finalText);
	port.bind = bind;
	port.resume = resume;
	const client2 = await startGateway(port, mirrorConfig);
	expect(join(directory, "gateway.db")).toBe(dbPathBeforeRestart);
	await eventually(
		() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0,
		"recovered summon turn never completed",
		2_000,
	);
	await Bun.sleep(150);
	expect(parentSends(client1).length + parentSends(client2).length).toBe(1);
	expect(rows(PARENT_KEY)).toHaveLength(1);
	expect(database!.outbox.get(deliveryId)?.state).toBe("confirmed");

	// Once the trigger is settled, ordinary confirmed-delivery retention applies again.
	database!.transaction((tx) => database!.outbox.prune(tx, 7 * 86_400_000, Date.now() + 8 * 86_400_000));
	expect(database!.outbox.get(deliveryId)).toBeUndefined();
}, 20_000);

test("after the turn is fully settled, redelivering the identical summon message after a restart does not mirror again", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client1 = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client1);
	port.complete(send.opRef, "정상적으로 끝난 답변.");
	await eventually(() => parentSends(client1).length === 1, "mirror was not sent");
	await confirmDelivery(client1, "confirm-mirror", parentSends(client1)[0]!.payload.deliveryId as string);
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
	expect(database!.inbox.turnRow(send.opRef)?.turn_state).toBe("done");

	await server!.stop();
	server = undefined;
	database = undefined;
	port.bind = bind;
	port.resume = resume;
	const client2 = await startGateway(port, mirrorConfig);

	// The adapter (Discord backfill/reconnect) redelivers the exact same summon
	// message id after the restart; this must not open a new turn or mirror again.
	client2.send({
		v: "0.1",
		type: "request",
		id: "summon-redelivered",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "thread", conversationId: THREAD_ID, parentId: PARENT },
			text: "무슨 일이야?",
			messageId: THREAD_ID,
			recovery: true,
			engagement: { mentioned: false, group: true, authorId: SUMMON_AUTHOR },
		},
	});
	await eventually(
		() => client2.frames.some((frame) => frame.id === "summon-redelivered"),
		"redelivery did not respond",
	);
	await Bun.sleep(150);
	expect(port.sends).toHaveLength(1);
	expect(parentSends(client1).length + parentSends(client2).length).toBe(1);
	expect(rows(PARENT_KEY)).toHaveLength(1);
});

// Known limit: delivery is at-least-once. A gateway that dies after the platform
// accepted the mirror but before `delivery.confirm` cannot tell that apart from
// a send that never happened, so it replays the row, labelled as a possible duplicate.
test("a mirror sent but not confirmed before a restart IS resent once, flagged as a possible duplicate", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client1 = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client1);
	port.complete(send.opRef, "확인 전에 죽는 답변");
	await eventually(() => parentSends(client1).length === 1, "mirror was not actually sent to the parent root");
	const deliveryId = parentSends(client1)[0]!.payload.deliveryId as string;
	await eventually(() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0, "summon turn never settled");
	client1.send({ v: "0.1", type: "request", id: "inflight-mirror", verb: "delivery.inflight", params: { deliveryId } });
	await eventually(() => database!.outbox.get(deliveryId)?.state === "inflight", "delivery was not marked inflight");

	await server!.stop();
	server = undefined;
	database = undefined;
	const client2 = await startGateway(port, mirrorConfig);
	await eventually(() => parentSends(client2).length === 1, "unconfirmed mirror was not replayed", 2_000);

	expect(parentSends(client2)[0]!.payload.deliveryId).toBe(deliveryId);
	expect(parentSends(client2)[0]!.payload.redelivered).toBe(true);
	expect(parentSends(client2)[0]!.payload.duplicateWarning).toBe(true);
	expect(rows(PARENT_KEY)).toHaveLength(1);
}, 20_000);

test("a crash after the mirror's outbox row and context commit but before its daily-capture intent recovers the capture on retry", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	const dbPath = join(directory, "gateway.db");
	const finalText = "충돌 창 이후 복구된 거울 답변";
	await server!.stop();
	server = undefined;
	database = undefined;
	const mirrorId = deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY);
	const mirrorOrigin: OriginRef = { platform: "discord", kind: "channel", conversationId: PARENT };
	const seeded = await Store.open(dbPath);
	try {
		seeded.transaction((tx) => {
			seeded.outbox.create(tx, {
				deliveryId: mirrorId,
				turnId: "crashed-mirror-turn",
				originKey: PARENT_KEY,
				payloadJson: JSON.stringify({
					turnId: "crashed-mirror-turn",
					origin: mirrorOrigin,
					role: "assistant",
					text: finalText,
					final: false,
					deliveryId: mirrorId,
				}),
			});
			seeded.inbox.contextRecord(tx, {
				messageId: `post/${mirrorId}`,
				originKey: PARENT_KEY,
				authorName: `you (posted here from discord thread ${THREAD_ID})`,
				body: finalText,
			});
		});
		expect(seeded.memory.get(deterministicPostMemoryIntentId(mirrorId))).toBeUndefined();
	} finally {
		seeded.close();
	}
	port.seedOperation(send.opRef, send.sessionId, "terminal_ok", finalText);
	port.bind = bind;
	port.resume = resume;
	await startGateway(port, mirrorConfig);
	await eventually(
		() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0,
		"recovered summon turn never completed",
		2_000,
	);
	const intentId = deterministicPostMemoryIntentId(mirrorId);
	const intent = database!.memory.get(intentId);
	expect(intent).toBeDefined();
	expect(JSON.parse(intent!.payload_json)).toMatchObject({
		kind: "daily_capture",
		originRefJson: JSON.stringify(mirrorOrigin),
		replyText: finalText,
	});
	expect(rows(PARENT_KEY)).toHaveLength(1);
	expect(database!.inbox.contextRowByMessage(PARENT_KEY, `post/${mirrorId}`)?.body).toBe(finalText);
}, 20_000);

// --- Legacy sealed numeric terminal plans (pre-mirror base crash / upgrade recovery) ---

test("actor recovery of a legacy sealed numeric plan mirrors the persisted local terminal answer, not the unrecoverable fallback notice", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	const dbPath = join(directory, "gateway.db");
	await server!.stop();
	server = undefined;
	database = undefined;
	const localId = deterministicTerminalDeliveryId(THREAD_KEY, THREAD_ID, 0);
	const seeded = await Store.open(dbPath);
	try {
		seeded.transaction((tx) => {
			seeded.inbox.claimTerminal(tx, send.opRef, 0, localId);
			seeded.outbox.create(tx, {
				deliveryId: localId,
				turnId: send.opRef,
				originKey: THREAD_KEY,
				payloadJson: JSON.stringify({ text: "복구된 원래 답변" }),
			});
			seeded.outbox.confirm(tx, localId);
			sealTerminalPlan(seeded, send.opRef);
			seeded.core.metaSet(`terminal_text_miss:${send.opRef}`, String(Date.now() - 120_000));
		});
	} finally {
		seeded.close();
	}
	port.seedOperation(send.opRef, send.sessionId, "terminal_ok", "");
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	port.bind = bind;
	port.resume = resume;
	await startGateway(port, mirrorConfig);
	await eventually(
		() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0,
		"recovered summon turn never completed",
		2_000,
	);
	const parentRows = rows(PARENT_KEY);
	expect(parentRows).toHaveLength(1);
	expect(parentRows[0]!.delivery_id).toBe(deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY));
	const mirroredText = JSON.parse(parentRows[0]!.payload_json).text as string;
	expect(mirroredText).toBe("복구된 원래 답변");
	expect(isLegacyTerminalFallbackNotice(mirroredText)).toBe(false);
	expect(JSON.parse(database!.inbox.turnRow(send.opRef)?.terminal_delivery_id ?? "null")).toMatchObject({
		0: localId,
		"summon-mirror": deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY),
	});
}, 20_000);

test("active recovery of an unsealed partial legacy terminal map mirrors the complete recovered answer, not the stale fragment", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	const dbPath = join(directory, "gateway.db");
	await server!.stop();
	server = undefined;
	database = undefined;
	const localId = deterministicTerminalDeliveryId(THREAD_KEY, THREAD_ID, 0);
	const seeded = await Store.open(dbPath);
	try {
		// A base crash persisted one local numeric claim and its confirmed row
		// without later parts or a sealed plan. It must not be restored as the
		// answer while active recovery has the complete answer.
		seeded.transaction((tx) => {
			seeded.inbox.claimTerminal(tx, send.opRef, 0, localId);
			seeded.outbox.create(tx, {
				deliveryId: localId,
				turnId: send.opRef,
				originKey: THREAD_KEY,
				payloadJson: JSON.stringify({ text: "조각난 이전 답변" }),
			});
			seeded.outbox.confirm(tx, localId);
		});
	} finally {
		seeded.close();
	}
	port.seedOperation(send.opRef, send.sessionId, "terminal_ok", "완성된 복구 답변");
	port.bind = bind;
	port.resume = resume;
	await startGateway(port, mirrorConfig);
	await eventually(
		() => database!.inbox.nonterminalTurns(THREAD_KEY).length === 0,
		"recovered summon turn never completed",
		2_000,
	);
	const parentRows = rows(PARENT_KEY);
	expect(parentRows).toHaveLength(1);
	expect(parentRows[0]!.delivery_id).toBe(deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY));
	expect(JSON.parse(parentRows[0]!.payload_json).text).toBe("완성된 복구 답변");
}, 20_000);

test("stale reconciliation of a legacy sealed numeric plan creates the summon mirror from persisted local text before completing the trigger", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	const dbPath = join(directory, "gateway.db");
	await server!.stop();
	server = undefined;
	database = undefined;
	const localId = deterministicTerminalDeliveryId(THREAD_KEY, THREAD_ID, 0);
	const seeded = await Store.open(dbPath);
	try {
		seeded.transaction((tx) => {
			seeded.inbox.claimTerminal(tx, send.opRef, 0, localId);
			seeded.outbox.create(tx, {
				deliveryId: localId,
				turnId: send.opRef,
				originKey: THREAD_KEY,
				payloadJson: JSON.stringify({ text: "기존에 전달된 답변" }),
			});
			seeded.outbox.confirm(tx, localId);
			sealTerminalPlan(seeded, send.opRef);
			seeded.core
				.groupDb("inbox")
				.prepare("UPDATE inbound_messages SET received_at = ? WHERE turn_op_ref = ? AND turn_role = 'trigger'")
				.run(tx, new Date(Date.now() - 20 * 60_000).toISOString(), send.opRef);
		});
	} finally {
		seeded.close();
	}
	// The actor cannot inspect the old operation, so only stale reconciliation can
	// settle the sealed plan.
	port.forgetOperation(send.opRef);
	port.bind = bind;
	port.resume = resume;
	await startGateway(port, mirrorConfig, undefined, { reconcileIntervalMs: 20, deliverySweepIntervalMs: 20 });
	await eventually(
		() => database!.inbox.turnRow(send.opRef)?.state === "done",
		"stale reconciliation did not complete the legacy plan",
		2_000,
	);
	const parentRows = rows(PARENT_KEY);
	expect(parentRows).toHaveLength(1);
	expect(parentRows[0]!.delivery_id).toBe(deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY));
	expect(JSON.parse(parentRows[0]!.payload_json).text).toBe("기존에 전달된 답변");
	expect(JSON.parse(database!.inbox.turnRow(send.opRef)?.terminal_delivery_id ?? "null")).toMatchObject({
		0: localId,
		"summon-mirror": deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY),
	});
}, 20_000);

test("a base-format forum/media Discord origin without threadParentType fails closed during legacy mirror recovery", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client = await startGateway(port, mirrorConfig);
	const send = await startSummonTurn(port, client);
	const dbPath = join(directory, "gateway.db");
	await server!.stop();
	server = undefined;
	database = undefined;
	const localId = deterministicTerminalDeliveryId(THREAD_KEY, THREAD_ID, 0);
	const mirrorId = deterministicSummonMirrorDeliveryId(THREAD_KEY, PARENT_KEY);
	// Base-format origin persisted before #1035: parentId and threadVisibility
	// exist, but the parent-channel type is absent even though the real parent is
	// a forum/media channel. Legacy recovery must fail closed, not enqueue an
	// ordinary channel delivery Discord rejects.
	const baseFormatOrigin = JSON.stringify({
		platform: "discord",
		kind: "thread",
		conversationId: THREAD_ID,
		parentId: PARENT,
		threadVisibility: "public",
	});
	const seeded = await Store.open(dbPath);
	try {
		seeded.transaction((tx) => {
			seeded.core
				.groupDb("inbox")
				.prepare("UPDATE inbound_messages SET origin_ref_json = ? WHERE turn_op_ref = ? AND turn_role = 'trigger'")
				.run(tx, baseFormatOrigin, send.opRef);
			seeded.inbox.claimTerminal(tx, send.opRef, 0, localId);
			seeded.outbox.create(tx, {
				deliveryId: localId,
				turnId: send.opRef,
				originKey: THREAD_KEY,
				payloadJson: JSON.stringify({ text: "기존에 전달된 답변" }),
			});
			seeded.outbox.confirm(tx, localId);
			sealTerminalPlan(seeded, send.opRef);
			seeded.core
				.groupDb("inbox")
				.prepare("UPDATE inbound_messages SET received_at = ? WHERE turn_op_ref = ? AND turn_role = 'trigger'")
				.run(tx, new Date(Date.now() - 20 * 60_000).toISOString(), send.opRef);
		});
	} finally {
		seeded.close();
	}
	port.forgetOperation(send.opRef);
	port.bind = bind;
	port.resume = resume;
	const restartedClient = await startGateway(port, mirrorConfig, undefined, {
		reconcileIntervalMs: 20,
		deliverySweepIntervalMs: 20,
	});
	await eventually(
		() => database!.inbox.turnRow(send.opRef)?.state === "done",
		"stale reconciliation did not complete the legacy plan",
		2_000,
	);
	expect(rows(PARENT_KEY)).toHaveLength(0);
	expect(database!.inbox.contextRowByMessage(PARENT_KEY, `post/${mirrorId}`)).toBeUndefined();
	expect(parentSends(restartedClient)).toHaveLength(0);
	const claims = JSON.parse(database!.inbox.turnRow(send.opRef)?.terminal_delivery_id ?? "null");
	expect(claims).toMatchObject({ 0: localId });
	expect(claims).not.toHaveProperty("summon-mirror");
}, 20_000);
