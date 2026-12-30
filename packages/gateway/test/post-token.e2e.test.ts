import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { OriginRef } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { deterministicPostDeliveryId } from "../src/orchestrator/tail-runner";
import { type GatewayServer, replyTargetConversation, resolvePostTarget, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

/**
 * [POST:<origin key>] (owner request 2026-10-01): a part of a persona answer
 * goes to another configured channel of the same platform - the "work done"
 * line in a report room - through the ordinary delivery ledger, once.
 */

const HERE = "discord/channel/chan-1";
const REPORT = "discord/channel/report-room";
const channels: GatewayConfig["channels"] = {
	"chan-1": { engagement: "open" },
	"report-room": { engagement: "open" },
	"154470000000000001": { engagement: "open" },
	"slack:C9": { engagement: "open" },
};

test.each(["plain", "parent-reply", "explicit-post"] as const)("Discord thread routing: %s", async (mode) => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const parent = "154470000000000001";
	const thread = "154470000000000002";
	const trigger = testIdToSnowflake("d1");
	client.send({
		v: "0.1",
		type: "request",
		id: "thread",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "thread", conversationId: thread, parentId: parent },
			text: "check GitHub login",
			messageId: trigger,
			engagement: { mentioned: true, group: true, authorId: "human-1" },
		},
	});
	await eventually(() => port.sends.length > 0, "thread turn was not sent");
	const text =
		mode === "parent-reply"
			? `[REPLY:${parent}] Checked`
			: mode === "explicit-post"
				? `[POST:discord/channel/${parent}] 작업 완료 [POSTDONE]`
				: "Checked";
	port.complete(port.sends.at(-1)!.opRef, text);
	await eventually(() => messages(client).length > 0, "reply was not delivered");
	const payload = messages(client)[0].payload;
	if (mode === "explicit-post") {
		expect(payload.origin).toMatchObject({ kind: "channel", conversationId: parent });
	} else {
		expect(payload.origin).toMatchObject({ kind: "thread", conversationId: thread, parentId: parent });
		expect(payload.replyToMessageId).toBe(trigger);
	}
	client.close();
});

test("GitHub auth status denies an unauthenticated caller before looking up a lane", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	client.send({
		v: "0.1",
		type: "request",
		id: "auth",
		verb: "work.status",
		params: { name: "foreign", githubAuth: true },
	});
	await eventually(() => client.frames.some((frame) => frame.id === "auth"), "status response missing");
	expect(client.frames.find((frame) => frame.id === "auth")).toMatchObject({ error: { code: "unauthorized" } });
	client.close();
});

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

function gatewayConfig(): GatewayConfig {
	return {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		locale: "ko",
		channels,
	};
}

async function startGateway(port: ScriptedSessionPort) {
	if (!directory) directory = await mkdtemp(join(tmpdir(), "gajaeway-post-"));
	const config = gatewayConfig();
	database = await Store.open(config.dbPath);
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database?.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	for (let attempt = 0; attempt < 60 && client.frames.length < 1; attempt++) await Bun.sleep(5);
	return client;
}

// Convert test ID to a realistic Discord snowflake (17-20 digits)
function testIdToSnowflake(id: string): string {
	// Generate a deterministic snowflake from the test ID
	// Use timestamp-based snowflake format: 18 digits is typical
	const base = 154470000000000000n; // Base snowflake value
	const idNum = id.charCodeAt(0) * 100 + Number.parseInt(id.slice(1), 10);
	return (base + BigInt(idNum)).toString();
}

function sendChannelMessage(client: { send(value: unknown): void }, id: string, text: string): void {
	client.send({
		v: "0.1",
		type: "request",
		id,
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "channel", conversationId: "chan-1" },
			text,
			messageId: testIdToSnowflake(id),
			engagement: { mentioned: true, group: true, authorId: "human-1" },
		},
	});
}

function messages(client: { frames: any[] }): any[] {
	return client.frames.filter((frame: any) => frame.type === "event" && frame.event === "chat.message");
}

function rows(originKey: string) {
	return database!.outbox.rows().filter((row) => row.origin_key === originKey);
}

async function eventually(predicate: () => boolean, message: string, attempts = 400): Promise<void> {
	for (let attempt = 0; attempt < attempts; attempt++) {
		if (predicate()) return;
		await Bun.sleep(5);
	}
	expect(predicate(), message).toBe(true);
}

async function startTurn(port: ScriptedSessionPort, client: Awaited<ReturnType<typeof startGateway>>, id: string) {
	// Korean trigger makes this a Korean conversation: scripted terminal answers must be Korean or the language guard holds them.
	sendChannelMessage(client, id, "끝나면 업무보고에 올려");
	await eventually(() => port.sends.length >= 1, "turn was not sent");
	return port.sends.at(-1)!;
}

test("resolvePostTarget accepts only configured channels of the current platform", () => {
	const here: OriginRef = { platform: "discord", kind: "channel", conversationId: "chan-1" };
	const config = { channels } as GatewayConfig;
	expect(resolvePostTarget(REPORT, here, config)).toMatchObject({ ok: true, key: REPORT });
	expect(resolvePostTarget(` ${REPORT} `, here, config)).toMatchObject({ ok: true, key: REPORT });
	for (const [raw, reason] of [
		["discord/channel/unlisted", "unconfigured_channel"],
		["discord/dm/report-room/peer=u1", "not_a_channel"],
		["discord/thread/t1/parent=report-room", "not_a_channel"],
		["slack/channel/C9", "other_platform"],
		[HERE, "current_conversation"],
		["#업무보고", "invalid_origin_key"],
		["discord/channel", "invalid_origin_key"],
		["", "invalid_origin_key"],
	] as const)
		expect(resolvePostTarget(raw, here, config)).toEqual({ ok: false, reason });
});

test("resolvePostTarget reads every spelling models use for a configured channel", () => {
	const here: OriginRef = { platform: "discord", kind: "channel", conversationId: "chan-1" };
	const report: OriginRef = { platform: "discord", kind: "channel", conversationId: "report-room" };
	const config: GatewayConfig = { ...({ channels } as GatewayConfig), handoffTargets: { 업무보고: report } };
	for (const raw of ["discord:report-room", "<#report-room>", "<#report-room|업무보고>", "report-room", "업무보고"])
		expect(resolvePostTarget(raw, here, config)).toMatchObject({ ok: true, key: REPORT });
	expect(resolvePostTarget("chan-1", here, config)).toEqual({ ok: false, reason: "current_conversation" });
	expect(resolvePostTarget("unlisted", here, config)).toEqual({ ok: false, reason: "unconfigured_channel" });
	expect(resolvePostTarget("slack:C9", here, config)).toEqual({ ok: false, reason: "other_platform" });
});

test("[REPLY:] names a conversation only when it is one; a message id still threads here", () => {
	const here: OriginRef = { platform: "discord", kind: "channel", conversationId: "chan-1" };
	const config = { channels } as GatewayConfig;
	expect(replyTargetConversation(REPORT, here, config)).toMatchObject({ ok: true, key: REPORT });
	expect(replyTargetConversation("discord:report-room", here, config)).toMatchObject({ ok: true, key: REPORT });
	expect(replyTargetConversation("report-room", here, config)).toMatchObject({ ok: true, key: REPORT });
	expect(replyTargetConversation("chan-1", here, config)).toEqual({ ok: false, reason: "current_conversation" });
	// An explicit spelling of a room the persona may not post in is refused, not misread as a message id.
	expect(replyTargetConversation("discord:unlisted", here, config)).toEqual({
		ok: false,
		reason: "unconfigured_channel",
	});
	for (const messageId of ["1544704223634260038", "msg-42", "C1:9.0", "1726543210.123456"])
		expect(replyTargetConversation(messageId, here, config)).toBeUndefined();
});

test("[SEND:]/[POST:] blocks anywhere in a reply post once each; the text around them stays here", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "b1");
	port.complete(
		send.opRef,
		"배포 끝났습니다 [SEND:discord:report-room] 완료: 배포 [SENDDONE] 확인 부탁\n[POST:<#report-room>]\n두 번째 보고\n[POSTDONE]",
	);
	await eventually(() => rows(REPORT).length === 2, "both posts were not sent");
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "turn never settled");
	await Bun.sleep(50);
	expect(rows(REPORT).map((row) => JSON.parse(row.payload_json).text)).toEqual(["완료: 배포", "두 번째 보고"]);
	expect(rows(HERE).map((row) => JSON.parse(row.payload_json).text)).toEqual(["배포 끝났습니다", "확인 부탁"]);
	expect(messages(client).some((frame) => /\[(SEND|POST)/.test(frame.payload.text))).toBe(false);
});

test("[REPLY:<channel>] posts there; [REPLY:<message id>] in the same reply threads here", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "c1");
	const replyTarget = testIdToSnowflake("c1");
	port.complete(send.opRef, `[REPLY:discord:report-room] 보고 올립니다\n[BREAK]\n[REPLY:${replyTarget}] 여기 답`);
	await eventually(() => messages(client).length === 2, "both parts were not delivered");
	const delivered = messages(client).map((frame) => [
		frame.payload.origin.conversationId,
		frame.payload.text,
		frame.payload.replyToMessageId,
	]);
	expect(delivered).toContainEqual(["report-room", "보고 올립니다", undefined]);
	expect(delivered).toContainEqual(["chan-1", "여기 답", replyTarget]);
});

test("a [POST:] part goes to the configured target once, recorded there as the persona's own words", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "a1");
	port.complete(send.opRef, `여기 답\n[BREAK]\n[POST:${REPORT}] 완료: 배포 끝 <#chan-1>`);
	await eventually(() => messages(client).length === 2, "both parts were not delivered");
	const [here, report] = messages(client);
	expect(here.payload).toMatchObject({ text: "여기 답", origin: { conversationId: "chan-1" } });
	expect(report.payload).toMatchObject({
		text: "완료: 배포 끝 <#chan-1>",
		origin: { platform: "discord", kind: "channel", conversationId: "report-room" },
		final: false,
	});
	const postId = deterministicPostDeliveryId(HERE, REPORT, testIdToSnowflake("a1"), 1);
	expect(report.payload.deliveryId).toBe(postId);
	expect(rows(REPORT).map((row) => row.delivery_id)).toEqual([postId]);
	// The target's next turn reads the post as unread context from "you".
	const window = database!.transaction((tx) => database!.inbox.contextWindow(tx, REPORT, "next-trigger"));
	expect(window.rows.map((row) => [row.message_id, row.body])).toEqual([[`post/${postId}`, "완료: 배포 끝 <#chan-1>"]]);
	expect(window.rows[0]?.author_name).toStartWith("you (posted here from");
	// Once confirmed, a fresh target session sees it once in its recent history.
	expect(database!.transaction((tx) => database!.outbox.confirm(tx, postId))).toBe("transitioned");
	// A fresh target session sees it once, through the context row recentConversation reads.
	const since = new Date(Date.now() - 60_000).toISOString();
	const recent = database!.inbox.recentContext(REPORT, 20, since);
	expect(recent.map((entry) => entry.body)).toEqual(["완료: 배포 끝 <#chan-1>"]);
	expect(recent[0]?.id).toBe(`post/${postId}`);
	expect(recent[0]?.author).toStartWith("you (posted here from");
	// ...and not also as a confirmed delivery: the context row is the single carrier.
	expect(database!.outbox.confirmedConversation(REPORT, since, 20)).toHaveLength(0);
	// The source room's history keeps the local part only.
	expect(rows(HERE).map((row) => JSON.parse(row.payload_json).text)).toEqual(["여기 답"]);
});

test("an interrupted cross-post between ledger and context is repaired on recovery and resolves its alias", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const postId = deterministicPostDeliveryId(HERE, REPORT, testIdToSnowflake("r1"), 0);
	const postOrigin = { platform: "discord", kind: "channel", conversationId: "report-room" } as const;
	const payload = {
		deliveryId: postId,
		turnId: "recovered-post",
		origin: postOrigin,
		role: "assistant",
		text: "recovered cross post",
		final: false,
	};
	// Interruption window: the ledger row exists, its context row does not.
	database!.transaction((tx) => {
		database!.outbox.create(tx, {
			deliveryId: postId,
			turnId: payload.turnId,
			originKey: REPORT,
			payloadJson: JSON.stringify(payload),
		});
	});
	expect(database!.inbox.contextRowByMessage(REPORT, `post/${postId}`)).toBeUndefined();
	// A reconnecting adapter's hello sweep repairs the context before replaying the delivery.
	const adapter = await connect(gatewayConfig().socketPath);
	adapter.send({
		v: "0.1",
		type: "hello",
		payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
	});
	await eventually(
		() =>
			adapter.frames.some(
				(frame) => frame.type === "event" && frame.event === "chat.message" && frame.payload.deliveryId === postId,
			),
		"cross-post was not recovered",
	);
	const row = database!.inbox.contextRowByMessage(REPORT, `post/${postId}`);
	expect(row?.body).toBe(payload.text);
	expect(row?.author_name).toStartWith("you (posted here from");
	const platformMessageId = testIdToSnowflake("p1");
	client.send({
		v: "0.1",
		type: "request",
		id: "confirm-post",
		verb: "delivery.confirm",
		params: { deliveryId: postId, platformMessageId },
	});
	await eventually(
		() => database!.inbox.lookupMessageIdAlias(platformMessageId, REPORT) === `post/${postId}`,
		"alias was not recorded",
	);
	adapter.close();
	client.close();
});

test("a refused target keeps the part here with the token stripped", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "f1");
	const logged: string[] = [];
	const original = console.error;
	console.error = (...args: unknown[]) => {
		logged.push(args.map(String).join(" "));
		original(...args);
	};
	try {
		port.complete(
			send.opRef,
			[
				"[POST:discord/channel/unlisted] 미등록",
				"[POST:discord/dm/report-room/peer=u1] 디엠",
				"[POST:discord/thread/t1/parent=report-room] 스레드",
				"[POST:slack/channel/C9] 슬랙",
				"[POST:업무보고] 형식오류",
			].join("\n[BREAK]\n"),
		);
		await eventually(() => messages(client).length === 5, "refused parts were not delivered here");
	} finally {
		console.error = original;
	}
	expect(messages(client).map((frame) => [frame.payload.origin.conversationId, frame.payload.text])).toEqual([
		["chan-1", "미등록"],
		["chan-1", "디엠"],
		["chan-1", "스레드"],
		["chan-1", "슬랙"],
		["chan-1", "형식오류"],
	]);
	expect(database!.outbox.rows().every((row) => row.origin_key === HERE)).toBe(true);
	const refusals = logged.filter((line) => line.includes("gateway post target refused"));
	expect(refusals.map((line) => line.match(/reason=(\w+)/)?.[1])).toEqual([
		"unconfigured_channel",
		"not_a_channel",
		"not_a_channel",
		"other_platform",
		"invalid_origin_key",
	]);
});

test("[REPLY:] in a [POST:] part is ignored: the post carries no reply target", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "r1");
	port.complete(send.opRef, `[POST:${REPORT}] [REPLY:msg-9] 완료되었습니다`);
	await eventually(() => messages(client).length === 1, "post was not delivered");
	const [post] = messages(client);
	expect(post.payload).toMatchObject({ text: "완료되었습니다", origin: { conversationId: "report-room" } });
	expect(post.payload.replyToMessageId).toBeUndefined();
});

test("a silent terminal still sends a held post exactly once", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "s2");
	port.emitAssistant(send.sessionId, `[POST:${REPORT}] 보고`, "post-mid", send.opRef);
	port.emitAssistant(send.sessionId, "[SILENT]", "silent-final", send.opRef);
	port.complete(send.opRef, "[SILENT]");
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "turn never settled");
	expect(rows(REPORT)).toHaveLength(1);
	expect(rows(HERE)).toHaveLength(0);
});

test("mid-work speech holds a [POST:] part; the terminal answer posts it exactly once", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "h1");
	port.emitTool(send.sessionId);
	// Speech that only appeared mid-work, and the final answer streamed ahead of its terminal.
	port.emitAssistant(send.sessionId, `작업 중\n[BREAK]\n[POST:${REPORT}] 중간에만 쓴 보고`, null, send.opRef);
	port.emitAssistant(send.sessionId, `[POST:${REPORT}] 최종 보고`, "evt-final", send.opRef);
	await Bun.sleep(100);
	expect(rows(REPORT)).toHaveLength(0);
	expect(messages(client)).toHaveLength(0);
	port.complete(send.opRef, `[POST:${REPORT}] 최종 보고`);
	await eventually(() => rows(REPORT).length === 2, "held and final posts were not sent");
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "turn never settled");
	await Bun.sleep(50);
	expect(rows(REPORT).map((row) => JSON.parse(row.payload_json).text)).toEqual(["최종 보고", "중간에만 쓴 보고"]);
	expect(messages(client).filter((frame) => frame.payload.origin.conversationId === "report-room")).toHaveLength(2);
});

test("suppressed mid-work narration still applies its reaction and holds its POST for the turn end (#914)", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "p1");
	port.emitTool(send.sessionId, { toolName: "read" });
	port.emitToolEnd(send.sessionId, "read");
	port.emitAssistant(send.sessionId, "write.ts를 수정합니다. [POST:report-room] 이거 보세요", "post-mid", send.opRef);
	port.emitAssistant(send.sessionId, "[REACT:eyes] write.ts를 수정합니다.  \n", "reaction-mid", send.opRef);
	await Bun.sleep(100);
	// The reaction is not narration; no narration text and no post leave before the end.
	expect(database!.outbox.rows().map((row) => Boolean(JSON.parse(row.payload_json).reaction))).toEqual([true]);
	port.complete(send.opRef, "편집을 마쳤습니다.");
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "turn never settled");
	expect(rows(REPORT).map((row) => JSON.parse(row.payload_json).text)).toEqual(["이거 보세요"]);
	const localPayloads = rows(HERE).map((row) => JSON.parse(row.payload_json));
	expect(localPayloads.filter((payload) => !payload.reaction).map((payload) => payload.text)).toEqual([
		"편집을 마쳤습니다.",
	]);
	expect(localPayloads.filter((payload) => payload.reaction)).toHaveLength(1);
	expect(localPayloads.find((payload) => payload.reaction)?.reaction).toMatchObject({
		emojiName: "eyes",
		targetMessageId: testIdToSnowflake("p1"),
	});
});

test("a second terminal pass or a regenerated answer for the same trigger posts nothing again", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "d1");
	port.complete(send.opRef, `[POST:${REPORT}] 한 번만`);
	await eventually(() => rows(REPORT).length === 1, "post was not sent");
	const postId = deterministicPostDeliveryId(HERE, REPORT, testIdToSnowflake("d1"), 0);
	expect(rows(REPORT)[0]?.delivery_id).toBe(postId);
	// The slot is owned: a regenerated answer's claim returns the existing post.
	expect(
		database!.transaction((tx) =>
			database!.inbox.claimTerminal(
				tx,
				send.opRef,
				0,
				deterministicPostDeliveryId(HERE, "discord/channel/x", testIdToSnowflake("d1"), 0),
			),
		),
	).toBe(postId);
	expect(database!.transaction((tx) => database!.inbox.contextWindow(tx, REPORT, "next")).rows).toHaveLength(1);
	expect(rows(REPORT)).toHaveLength(1);
});

test("the post survives a gateway restart exactly once: held before the crash, posted by the recovered terminal", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client = await startGateway(port);
	const send = await startTurn(port, client, "s1");
	port.emitTool(send.sessionId);
	port.emitAssistant(send.sessionId, `로컬 답\n[BREAK]\n[POST:${REPORT}] 재시작 보고`, "evt-final-s1", send.opRef);
	await Bun.sleep(100);
	expect(messages(client)).toHaveLength(0);
	expect(rows(REPORT)).toHaveLength(0);
	await server!.stop();
	server = undefined;
	port.seedOperation(send.opRef, send.sessionId, "terminal_ok", `로컬 답\n[BREAK]\n[POST:${REPORT}] 재시작 보고`);
	port.bind = bind;
	port.resume = resume;
	await startGateway(port);
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "recovered turn never completed", 2_000);
	expect(rows(REPORT).map((row) => [row.delivery_id, JSON.parse(row.payload_json).text])).toEqual([
		[deterministicPostDeliveryId(HERE, REPORT, testIdToSnowflake("s1"), 1), "재시작 보고"],
	]);
	// The recovered final answer delivers the previously suppressed local part.
	expect(rows(HERE)).toHaveLength(1);
}, 20_000);

test("a refused mid-work POST body is delivered at the terminal", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "r1");
	port.emitAssistant(send.sessionId, "[POST:discord/channel/unlisted] 거부된 중간 보고", "refused-mid", send.opRef);
	await Bun.sleep(100);
	expect(messages(client)).toHaveLength(0);
	expect(rows(HERE)).toHaveLength(0);
	port.complete(send.opRef, "다른 최종 답변입니다.");
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "turn never settled");
	const localTexts = messages(client)
		.filter((frame) => frame.payload.origin.conversationId === "chan-1" && !frame.payload.reaction)
		.map((frame) => frame.payload.text);
	expect(localTexts).toEqual(["다른 최종 답변입니다.", "거부된 중간 보고"]);
	expect(rows(HERE).some((row) => JSON.parse(row.payload_json).text === "거부된 중간 보고")).toBe(true);
});

test("a unique held mid-work POST omitted by the recovered terminal is posted once after restart", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const client = await startGateway(port);
	const send = await startTurn(port, client, "s3");
	port.emitTool(send.sessionId);
	port.emitAssistant(send.sessionId, `[POST:${REPORT}] 고유 재시작 보고`, "evt-held-s3", send.opRef);
	await Bun.sleep(100);
	expect(rows(REPORT)).toHaveLength(0);
	expect(JSON.parse(database!.core.metaGet(`held-posts:${send.opRef}`) ?? "[]")).toHaveLength(1);
	await server!.stop();
	server = undefined;
	port.seedOperation(send.opRef, send.sessionId, "terminal_ok", "최종 답만");
	port.bind = bind;
	port.resume = resume;
	await startGateway(port);
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "recovered turn never completed", 2_000);
	expect(rows(REPORT).map((row) => JSON.parse(row.payload_json).text)).toEqual(["고유 재시작 보고"]);
	expect(rows(HERE).map((row) => JSON.parse(row.payload_json).text)).toContain("최종 답만");
	expect(database!.core.metaGet(`held-posts:${send.opRef}`)).toBeUndefined();
}, 20_000);

test("a silent [POST:] part sends its file to the addressed channel, never to this one", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "m1");
	port.complete(send.opRef, `[POST:${REPORT}] [SILENT] internal note\nMEDIA:/absolute/report.txt`);
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "turn never settled");
	expect(rows(REPORT).map((row) => JSON.parse(row.payload_json).text)).toEqual(["MEDIA:/absolute/report.txt"]);
	expect(rows(HERE)).toHaveLength(0);
});

test("a silent [REPLY:channel] part sends its file to the addressed channel, never to this one", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "m1");
	port.complete(send.opRef, `[REPLY:discord:report-room] [SILENT] internal note\nMEDIA:/absolute/report.txt`);
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "turn never settled");
	expect(rows(REPORT).map((row) => JSON.parse(row.payload_json).text)).toEqual(["MEDIA:/absolute/report.txt"]);
	expect(rows(HERE)).toHaveLength(0);
});

test.each([
	["POST", "silent", `[POST:${REPORT}]`, "[SILENT] internal note"],
	["REPLY", "silent", "[REPLY:discord:report-room]", "[SILENT] internal note"],
	["POST", "shutup", `[POST:${REPORT}]`, "[SHUTUP]"],
	["REPLY", "shutup", "[REPLY:discord:report-room]", "[SHUTUP]"],
] as const)("a held Discord %s %s part routes its native MEDIA post at turn end", async (_kind, _marker, route, note) => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "h1");
	port.emitAssistant(send.sessionId, `${route} ${note}\nMEDIA:/absolute/report.txt`, "held-routed-media", send.opRef);
	await eventually(
		() => database!.core.metaGet(`held-posts:${send.opRef}`) !== undefined,
		"routed attachment post was not held",
	);
	const held = JSON.parse(database!.core.metaGet(`held-posts:${send.opRef}`) ?? "[]");
	expect(held).toHaveLength(1);
	expect(held[0]).toMatchObject({ body: "MEDIA:/absolute/report.txt", post: { key: REPORT } });
	expect(database!.core.metaGet(`held-media:${send.opRef}`)).toBeUndefined();
	expect(rows(REPORT)).toHaveLength(0);
	expect(rows(HERE)).toHaveLength(0);
	port.complete(send.opRef, "최종 답만");
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "turn never settled");
	expect(rows(REPORT).map((row) => JSON.parse(row.payload_json).text)).toEqual(["MEDIA:/absolute/report.txt"]);
	expect(rows(HERE).map((row) => JSON.parse(row.payload_json).text)).toEqual(["최종 답만"]);
	expect(database!.core.metaGet(`held-posts:${send.opRef}`)).toBeUndefined();
	expect(database!.core.metaGet(`held-media:${send.opRef}`)).toBeUndefined();
});

test("a held Discord frame with routed and local copies of one MEDIA keeps both", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "h2");
	const attachment = "/absolute/chart.png";
	port.emitAssistant(
		send.sessionId,
		`[POST:${REPORT}] [SILENT] internal note\nMEDIA:${attachment}\n[BREAK]\n[SILENT]\nMEDIA:${attachment}`,
		"held-routed-and-local-media",
		send.opRef,
	);
	await eventually(
		() => database!.core.metaGet(`held-posts:${send.opRef}`) !== undefined,
		"routed attachment post was not held",
	);
	port.complete(send.opRef, "최종 답만");
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "turn never settled");
	expect(rows(REPORT).map((row) => JSON.parse(row.payload_json).text)).toEqual([`MEDIA:${attachment}`]);
	expect(rows(HERE).map((row) => JSON.parse(row.payload_json).text)).toEqual([`최종 답만\nMEDIA:${attachment}`]);
});

test.each([
	["POST", `[POST:${REPORT}]`],
	["REPLY", "[REPLY:discord:report-room]"],
])("a routed %s [SHUTUP] terminal keeps its file route when native media was held", async (_kind, route) => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const send = await startTurn(port, client, "m1");
	port.emitAssistant(send.sessionId, "MEDIA:/absolute/held.txt", "held-media", send.opRef);
	await eventually(
		() => database!.core.metaGet(`held-media:${send.opRef}`) !== undefined,
		"held media was not recorded",
	);
	port.complete(send.opRef, `${route} [SHUTUP]\nMEDIA:/absolute/terminal.txt`);
	await eventually(() => database!.inbox.nonterminalTurns(HERE).length === 0, "turn never settled");
	expect(rows(REPORT).map((row) => JSON.parse(row.payload_json).text)).toEqual(["MEDIA:/absolute/terminal.txt"]);
	expect(rows(HERE).map((row) => JSON.parse(row.payload_json).text)).toEqual(["MEDIA:/absolute/held.txt"]);
});

test("a silent thread reply to the parent channel keeps MEDIA in the thread and dedupes", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const client = await startGateway(port);
	const parent = "154470000000000001";
	const thread = "154470000000000002";
	const attachment = "/absolute/report.txt";
	const trigger = testIdToSnowflake("r1");
	client.send({
		v: "0.1",
		type: "request",
		id: "thread-silent-media",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "thread", conversationId: thread, parentId: parent },
			text: "check the report",
			messageId: trigger,
			engagement: { mentioned: true, group: true, authorId: "human-1" },
		},
	});
	await eventually(() => port.sends.length > 0, "thread turn was not sent");
	const send = port.sends.at(-1)!;
	port.complete(
		send.opRef,
		`[REPLY:${parent}] [SILENT] internal note\nMEDIA:${attachment}\n[BREAK]\nHere is the report\nMEDIA:${attachment}`,
	);
	await eventually(() => messages(client).length > 0, "thread reply was not delivered");
	const deliveries = messages(client);
	expect(deliveries).toHaveLength(1);
	expect(deliveries[0]!.payload).toMatchObject({
		text: `Here is the report\nMEDIA:${attachment}`,
		origin: { kind: "thread", conversationId: thread, parentId: parent },
	});
});
