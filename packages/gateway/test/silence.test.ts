import { afterEach, expect, test } from "bun:test";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { isShutupToken, isSilenceToken } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { DeliveryService, deterministicPostMemoryIntentId } from "../src/delivery/delivery";
import { MemoryClosureQueue } from "../src/memory/closure";
import {
	appendDaily,
	CorpusWriter,
	captureRoot,
	corpusEntries,
	initializeMemory,
	memoryGit,
	memoryRoot,
} from "../src/memory/doctrine";
import { searchMemory } from "../src/memory/retrieve";
import { buildSessionBootstrap } from "../src/persona/bootstrap";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import type { WriteTx } from "../src/store/tx";
import { attachTestBrokerOwnership, sessionPortFromResponder } from "./session-port.fake";

let directory = "";
let server: GatewayServer | undefined;
afterEach(async () => {
	await server?.stop();
	server = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

async function connect(socketPath: string): Promise<{ send(value: unknown): void; frames: any[]; close(): void }> {
	const frames: any[] = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			data(_socket, data) {
				buffered += Buffer.from(data).toString();
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) if (line) frames.push(JSON.parse(line));
			},
		},
	});
	return { send: (value) => socket.write(`${JSON.stringify(value)}\n`), frames, close: () => socket.end() };
}

async function eventually<T>(read: () => T, accept: (value: T) => boolean, label: string): Promise<T> {
	const deadline = Date.now() + 10_000;
	while (true) {
		const value = read();
		if (accept(value)) return value;
		if (Date.now() >= deadline) throw new Error(`timed out waiting for ${label}`);
		await Bun.sleep(5);
	}
}

/** An open channel: the adapter promotes human messages here, so every one reaches a turn. */
async function openChannelGateway(
	reply: string,
	origin:
		| { platform: "discord"; kind: "channel"; conversationId: string }
		| { platform: "loopback"; kind: "loopback"; conversationId: string } = {
		platform: "discord",
		kind: "channel",
		conversationId: "chan-1",
	},
	prepare?: (database: Store, config: GatewayConfig) => Promise<void> | void,
): Promise<{ frames: any[]; database: Store; sessionPort: ReturnType<typeof sessionPortFromResponder> }> {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "open" } },
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async () => reply,
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	if (prepare) await prepare(database, config);
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await eventually(
		() => client.frames,
		(frames) => frames.some((frame) => frame.type === "negotiated"),
		"socket negotiation",
	);
	const originKey =
		origin.platform === "loopback"
			? `loopback/loopback/${origin.conversationId}`
			: `discord/channel/${origin.conversationId}`;
	client.send({
		v: "0.1",
		type: "request",
		id: "c1",
		verb: "chat.send",
		params: {
			origin,
			text: "점심은 뭐 먹을까요?",
			messageId: "m1",
			...(origin.platform === "discord" ? { engagement: { mentioned: true, group: true, authorId: "human-1" } } : {}),
		},
	});
	await eventually(
		() => client.frames,
		(frames) => frames.some((frame) => frame.type === "response" && frame.id === "c1"),
		"chat.send response",
	);
	await eventually(
		() => database.inbox.pendingCount(originKey),
		(count) => count === 0,
		"turn settlement",
	);
	// A later response on the same connection proves every frame the turn wrote
	// before its inbound row was closed has already been parsed by the client.
	client.send({ v: "0.1", type: "request", id: "sync", verb: "gateway.status" });
	await eventually(
		() => client.frames,
		(frames) => frames.some((frame) => frame.type === "response" && frame.id === "sync"),
		"frame drain",
	);
	return { frames: client.frames, database, sessionPort };
}

test("silence tokens are matched exactly, after trimming and case folding", () => {
	for (const token of ["[SILENT]", "SILENT", "NO_REPLY", "NO REPLY", "  [silent]  ", "no_reply"])
		expect(isSilenceToken(token)).toBe(true);
	for (const text of ["[SILENT] but actually", "silence", "", "I will stay silent", "형님 [SILENT]"])
		expect(isSilenceToken(text)).toBe(false);
});

test("bracketing a silence token never turns it into a delivered message", () => {
	// `[SILENT]` was the only bracketed spelling in the catalog, so `[NO_REPLY]`
	// used to be delivered verbatim into the room.
	for (const token of ["[NO_REPLY]", "[NO REPLY]", "  [no_reply]  ", "[SILENT]", "SILENT"])
		expect(isSilenceToken(token)).toBe(true);
	// Stripping brackets must not turn prose into silence.
	for (const text of ["[reply please]", "[]", "[SILENT] but actually", "[NO_REPLY] just kidding"])
		expect(isSilenceToken(text)).toBe(false);
});

test("SHUTUP is recognized only in the first line, including beside control tokens", () => {
	for (const text of ["[SHUTUP]", "[shutup]\nignored", "[REACT:👍][SHUTUP]", "[REACT:👍] SHUTUP"])
		expect(isShutupToken(text)).toBe(true);
	for (const text of ["hello\n[SHUTUP]", "hello [SHUTUP]", "[SHUTUP] after", "[REACT:👍][SHUTUP] prose"])
		expect(isShutupToken(text)).toBe(false);
});

test("a silent turn in an open channel delivers nothing", async () => {
	const { frames } = await openChannelGateway("[SILENT]");
	expect(frames.some((frame) => frame.type === "response" && frame.id === "c1")).toBe(true);
	expect(frames.some((frame) => frame.type === "event" && frame.event === "chat.message")).toBe(false);
});

test("a leading [SILENT] reply preserves a native MEDIA attachment without the prose", async () => {
	const attachment = "/absolute/report.txt";
	const { frames } = await openChannelGateway(`[SILENT] routine note\nMEDIA:${attachment}`);
	const delivered = frames
		.filter((frame) => frame.type === "event" && frame.event === "chat.message")
		.map((frame) => frame.payload.text);
	expect(delivered).toEqual([`MEDIA:${attachment}`]);
});

test("a silent [BREAK] part keeps its native MEDIA line beside a spoken part", async () => {
	const attachment = "/absolute/report.txt";
	const { frames } = await openChannelGateway(
		`[SILENT] internal note\nMEDIA:${attachment}\n[BREAK]\n형님, 보고서 첨부했습니다.`,
	);
	const delivered = frames
		.filter((frame) => frame.type === "event" && frame.event === "chat.message")
		.map((frame) => frame.payload.text)
		.join("\n");
	expect(delivered).toContain(`MEDIA:${attachment}`);
	expect(delivered).toContain("보고서 첨부했습니다");
	expect(delivered).not.toContain("[SILENT]");
	expect(delivered).not.toContain("internal note");
});

test("a fenced [REPLY:id] example does not route a silent native MEDIA part", async () => {
	const attachment = "/absolute/report.txt";
	const fencedReply = "123456789012345678";
	const reply = ["[SILENT] internal note", "```text", `[REPLY:${fencedReply}]`, "```", `MEDIA:${attachment}`].join(
		"\n",
	);
	const { frames } = await openChannelGateway(reply);
	const delivered = frames
		.filter((frame) => frame.type === "event" && frame.event === "chat.message")
		.map((frame) => frame.payload);
	expect(delivered).toHaveLength(1);
	expect(delivered[0].text).toBe(`MEDIA:${attachment}`);
	expect(delivered[0].replyToMessageId).not.toBe(fencedReply);
});

test("a MEDIA line before a leading [SILENT] marker is preserved", async () => {
	const attachment = "/absolute/report.txt";
	const { frames } = await openChannelGateway(`MEDIA:${attachment}\n[SILENT] routine note`);
	const delivered = frames
		.filter((frame) => frame.type === "event" && frame.event === "chat.message")
		.map((frame) => frame.payload.text);
	expect(delivered).toEqual([`MEDIA:${attachment}`]);
});

test("a repeated MEDIA path across silent parts is delivered once", async () => {
	const attachment = "/absolute/report.txt";
	const reply = ["[SILENT] first", `MEDIA:${attachment}`, "[BREAK]", "[SILENT] second", `MEDIA:${attachment}`].join(
		"\n",
	);
	const { frames } = await openChannelGateway(reply);
	const delivered = frames
		.filter((frame) => frame.type === "event" && frame.event === "chat.message")
		.map((frame) => frame.payload.text);
	expect(delivered).toEqual([`MEDIA:${attachment}`]);
});

test("preserved silent MEDIA paths are partitioned to the adapter per-message limit", async () => {
	const paths = Array.from({ length: 11 }, (_, index) => `/absolute/report-${index}.txt`);
	const reply = `[SILENT] batch\n${paths.map((path) => `MEDIA:${path}`).join("\n")}`;
	const { frames } = await openChannelGateway(reply);
	const delivered = frames
		.filter((frame) => frame.type === "event" && frame.event === "chat.message")
		.map((frame) => frame.payload.text as string);
	expect(delivered).toHaveLength(2);
	expect(delivered[0]!.split("\n").filter((line) => line.startsWith("MEDIA:"))).toHaveLength(10);
	expect(delivered[1]!.split("\n").filter((line) => line.startsWith("MEDIA:"))).toHaveLength(1);
	expect(delivered.join("\n")).not.toContain("[SILENT]");
});

test("a [SHUTUP] reply preserves a native MEDIA attachment", async () => {
	const attachment = "/absolute/report.txt";
	const { frames } = await openChannelGateway(`[SHUTUP]\nMEDIA:${attachment}`);
	const delivered = frames
		.filter((frame) => frame.type === "event" && frame.event === "chat.message")
		.map((frame) => frame.payload.text);
	expect(delivered).toEqual([`MEDIA:${attachment}`]);
});

test("a silent reply with a fenced MEDIA example uploads nothing", async () => {
	const reply = ["[SILENT] example", "```text", "MEDIA:/absolute/report.txt", "```"].join("\n");
	const { frames } = await openChannelGateway(reply);
	expect(frames.some((frame) => frame.type === "event" && frame.event === "chat.message")).toBe(false);
});

test("a spoken turn in the same open channel does deliver", async () => {
	const { frames } = await openChannelGateway("형님, 점심은 국밥이 답입니다.");
	const message = frames.find((frame) => frame.type === "event" && frame.event === "chat.message");
	expect(message).toBeDefined();
	expect(message.payload.text).toContain("국밥");
});

test("a silent turn still marks its inbound message done so the queue does not stall", async () => {
	const { database } = await openChannelGateway("[SILENT]");
	expect(database.inbox.pendingCount("discord/channel/chan-1")).toBe(0);
});

test("a reply that begins with [SILENT] and prose delivers nothing", async () => {
	const reply = "[SILENT] PR #8551 재확인: 상태 MERGED (merged) — 상태 변화 없음, 보고할 차단 사유 없음.";
	const { frames, database } = await openChannelGateway(reply);
	expect(frames.some((frame) => frame.type === "event" && frame.event === "chat.message")).toBe(false);
	expect(database.inbox.recallRows().some((row) => row.text.includes("PR #8551"))).toBe(true);
});

test("a leading silent part in a [BREAK] reply does not discard a later spoken part", async () => {
	const { frames } = await openChannelGateway("[SILENT] internal note\n[BREAK]\n형님, PR #8551은 이미 머지되었습니다.");
	const delivered = frames
		.filter((frame) => frame.type === "event" && frame.event === "chat.message")
		.map((frame) => frame.payload.text)
		.join("\n");
	expect(delivered).toContain("PR #8551은 이미 머지되었습니다");
	expect(delivered).not.toContain("[SILENT]");
});

test("a fenced [BREAK]/[SILENT] example does not silence prose after the fence", async () => {
	const reply = [
		"프로토콜 예시입니다:",
		"```text",
		"[BREAK]",
		"[SILENT]",
		"```",
		"형님, 이 예시 뒤의 문장은 실제 답변입니다.",
	].join("\n");
	const { frames } = await openChannelGateway(reply);
	const delivered = frames
		.filter((frame) => frame.type === "event" && frame.event === "chat.message")
		.map((frame) => frame.payload.text);
	expect(delivered).toHaveLength(1);
	expect(delivered[0]).toContain("```text");
	expect(delivered[0]).toContain("[BREAK]");
	expect(delivered[0]).toContain("[SILENT]");
	expect(delivered[0]).toContain("실제 답변입니다");
});

test("reconnect revalidates pre-upgrade pending rows under the current silence policy", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-legacy-replay-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "open" } },
	};
	const database = await Store.open(config.dbPath);
	const sessionPort = sessionPortFromResponder({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async () => "[SILENT]",
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const origin = { platform: "discord", kind: "channel", conversationId: "chan-1" } as const;
	const payloads = [
		{
			deliveryId: "legacy-silent",
			turnId: "legacy-silent-turn",
			origin,
			role: "assistant",
			text: "[SILENT] routine report",
			final: true,
		},
		{
			deliveryId: "legacy-mixed",
			turnId: "legacy-mixed-turn",
			origin,
			role: "assistant",
			text: "[SILENT] internal note\n[BREAK]\nvisible legacy reply",
			final: true,
		},
		{
			deliveryId: "legacy-media",
			turnId: "legacy-media-turn",
			origin,
			role: "assistant",
			text: "MEDIA:/absolute/report.txt\n[SILENT] routine note",
			final: true,
		},
	];
	for (const payload of payloads) {
		database.transaction((tx) =>
			database.outbox.create(tx, {
				deliveryId: payload.deliveryId,
				turnId: payload.turnId,
				originKey: "discord/channel/chan-1",
				payloadJson: JSON.stringify(payload),
			}),
		);
	}
	const adapter = await connect(config.socketPath);
	adapter.send({
		v: "0.1",
		type: "hello",
		payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
	});
	await eventually(
		() => adapter.frames,
		(frames) =>
			frames.some(
				(frame) =>
					frame.type === "event" &&
					frame.event === "chat.message" &&
					frame.payload.deliveryId === "legacy-mixed" &&
					frame.payload.text === "visible legacy reply",
			),
		"mixed legacy row replay",
	);
	await eventually(
		() => adapter.frames,
		(frames) =>
			frames.some(
				(frame) =>
					frame.type === "event" &&
					frame.event === "chat.message" &&
					frame.payload.deliveryId === "legacy-media" &&
					frame.payload.text === "MEDIA:/absolute/report.txt",
			),
		"legacy media row replay",
	);
	await eventually(
		() => database.outbox.get("legacy-silent")?.state,
		(state) => state === "expired",
		"silent legacy row suppression",
	);
	expect(database.outbox.get("legacy-mixed")?.state).toBe("inflight");
	expect(database.outbox.get("legacy-media")?.state).toBe("inflight");
	expect(
		adapter.frames.some(
			(frame) =>
				frame.type === "event" && frame.event === "chat.message" && frame.payload.deliveryId === "legacy-silent",
		),
	).toBe(false);
	for (const frame of adapter.frames) {
		if (frame.type !== "event" || frame.event !== "chat.message") continue;
		expect(frame.payload.text).not.toContain("[SILENT]");
		expect(frame.payload.text).not.toContain("internal note");
	}
	adapter.close();
});

test("loopback terminal output drops silence-marked [BREAK] parts", async () => {
	const reply = "visible answer\n[BREAK]\nprivate note\n[SILENT]";
	const { frames, database } = await openChannelGateway(reply, {
		platform: "loopback",
		kind: "loopback",
		conversationId: "loopback",
	});
	const messages = frames.filter((frame) => frame.type === "event" && frame.event === "chat.message");
	expect(messages.map((frame) => frame.payload.text)).toEqual(["visible answer"]);
	await eventually(
		() => database.memory.rows(),
		(rows) => rows.some((row) => row.kind === "daily_capture"),
		"loopback daily capture",
	);
	const captures = database.memory
		.rows()
		.filter((row) => row.kind === "daily_capture")
		.map((row) => (JSON.parse(row.payload_json) as { replyText: string }).replyText);
	expect(captures).toContain("visible answer");
	expect(captures.some((text) => text.includes("private note") || text.includes("[SILENT]"))).toBe(false);
});

test("loopback terminal output keeps MEDIA text from a leading-silent part", async () => {
	const reply = "[SILENT] note\nMEDIA:/tmp/report.txt";
	const { frames, database } = await openChannelGateway(reply, {
		platform: "loopback",
		kind: "loopback",
		conversationId: "loopback",
	});
	const messages = frames.filter((frame) => frame.type === "event" && frame.event === "chat.message");
	expect(messages.map((frame) => frame.payload.text)).toEqual(["MEDIA:/tmp/report.txt"]);
	await eventually(
		() => database.memory.rows(),
		(rows) => rows.some((row) => row.kind === "daily_capture"),
		"loopback daily capture",
	);
	const captures = database.memory
		.rows()
		.filter((row) => row.kind === "daily_capture")
		.map((row) => (JSON.parse(row.payload_json) as { replyText: string }).replyText);
	expect(captures).toContain("MEDIA:/tmp/report.txt");
	expect(
		captures.some((text) => text.includes("private note") || text.includes("[SILENT]") || text.includes("note")),
	).toBe(false);
});

test("legacy silent cross-post suppression revokes its context and queued capture", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-post-suppress-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "post-target" } as const;
		const originKey = "discord/channel/post-target";
		const deliveryId = "gw-po-legacy-silent";
		const text = "[SILENT] queuedprivatepostmarker prose";
		const contextMessageId = `post/${deliveryId}`;
		const intentId = deterministicPostMemoryIntentId(deliveryId);
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "legacy-post-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "legacy-post-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.inbox.contextRecord(tx, {
				messageId: contextMessageId,
				originKey,
				authorName: "you (posted here)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
				}),
			});
		});
		expect(database.inbox.contextRowByMessage(originKey, contextMessageId)).toBeDefined();
		const suppressed: string[][] = [];
		const delivery = new DeliveryService(database, undefined, (ids) => suppressed.push([...ids]));
		expect(delivery.sweep(Date.now(), false, true).payloads).toHaveLength(0);
		expect(suppressed).toEqual([[deliveryId]]);
		expect(database.outbox.get(deliveryId)?.state).toBe("expired");
		expect(database.inbox.contextRowByMessage(originKey, contextMessageId)).toBeUndefined();
		expect(database.inbox.recentContext(originKey, 100, new Date(0).toISOString())).toEqual([]);
		expect(database.memory.get(intentId)?.state).toBe("quarantined");
		const queue = new MemoryClosureQueue(database, directory);
		await queue.initialize();
		expect(database.memory.get(intentId)?.quarantine_reason).toContain(`delivery_suppressed:${deliveryId}`);
		expect(await searchMemory(memoryRoot(directory), "queuedprivatepostmarker", 10)).toEqual([]);
		const root = memoryRoot(directory);
		for (const path of await corpusEntries(root)) {
			const content = await readFile(join(root, path), "utf8");
			expect(content).not.toContain(text);
		}
	} finally {
		database.close();
	}
});

test("replay rewrites a cross-post context and revokes a queued capture when silent parts are stripped", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-post-rewrite-queued-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "post-rewrite-queued" } as const;
		const originKey = "discord/channel/post-rewrite-queued";
		const deliveryId = "gw-po-legacy-media-rewrite-queued";
		const text = "[SILENT] queuedprivatepostmarker note\nMEDIA:/tmp/report.txt";
		const sanitized = "MEDIA:/tmp/report.txt";
		const intentId = deterministicPostMemoryIntentId(deliveryId);
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "legacy-post-rewrite-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "legacy-post-rewrite-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here from elsewhere)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
					deliveryId,
				}),
			});
		});
		const revoked: string[][] = [];
		const delivery = new DeliveryService(database, undefined, (ids) => revoked.push([...ids]));
		const swept = delivery.sweep(Date.now(), false, true);
		expect(swept.payloads.map((payload) => payload.text)).toEqual([sanitized]);
		expect(JSON.parse(database.outbox.get(deliveryId)?.payloadJson ?? "null")).toMatchObject({ text: sanitized });
		const context = database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`);
		expect(context?.body).toBe(sanitized);
		const recent = database.inbox.recentContext(originKey, 100, new Date(0).toISOString());
		expect(recent.map((row) => row.body)).toEqual([sanitized]);
		expect(recent.some((row) => row.body.includes("queuedprivatepostmarker"))).toBe(false);
		const intent = database.memory.get(intentId);
		expect(intent?.state).toBe("quarantined");
		expect(intent?.quarantine_reason).toContain(`delivery_suppressed:${deliveryId}`);
		expect(revoked).toEqual([[deliveryId]]);
		const queue = new MemoryClosureQueue(database, directory);
		await queue.initialize();
		expect(database.memory.get(intentId)?.state).toBe("quarantined");
		expect(await searchMemory(memoryRoot(directory), "queuedprivatepostmarker", 10)).toEqual([]);
		const root = memoryRoot(directory);
		for (const path of await corpusEntries(root)) {
			const content = await readFile(join(root, path), "utf8");
			expect(content).not.toContain("queuedprivatepostmarker");
			expect(content).not.toContain("[SILENT]");
		}
	} finally {
		database.close();
	}
});

test("replay rewrites a cross-post context and revokes a receipted capture when silent parts are stripped", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-post-rewrite-receipted-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "post-rewrite-receipted" } as const;
		const originKey = "discord/channel/post-rewrite-receipted";
		const deliveryId = "gw-po-legacy-media-rewrite-receipted";
		const text = "[SILENT] receiptedprivatepostmarker note\nMEDIA:/tmp/report.txt";
		const sanitized = "MEDIA:/tmp/report.txt";
		const intentId = deterministicPostMemoryIntentId(deliveryId);
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "legacy-post-receipted-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "legacy-post-receipted-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here from elsewhere)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
					deliveryId,
				}),
			});
		});
		const queue = new MemoryClosureQueue(database, directory);
		await queue.initialize();
		expect(database.memory.get(intentId)?.state).toBe("receipted");
		expect(await searchMemory(memoryRoot(directory), "receiptedprivatepostmarker", 10)).not.toEqual([]);
		const revoked: string[][] = [];
		const delivery = new DeliveryService(database, undefined, (ids) => revoked.push([...ids]));
		const swept = delivery.sweep(Date.now(), false, true);
		expect(swept.payloads.map((payload) => payload.text)).toEqual([sanitized]);
		expect(revoked).toEqual([[deliveryId]]);
		expect(database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`)?.body).toBe(sanitized);
		const recent = database.inbox.recentContext(originKey, 100, new Date(0).toISOString());
		expect(recent.map((row) => row.body)).toEqual([sanitized]);
		expect(recent.some((row) => row.body.includes("receiptedprivatepostmarker"))).toBe(false);
		const intent = database.memory.get(intentId);
		expect(intent?.state).toBe("quarantined");
		expect(intent?.quarantine_reason).toContain(`delivery_suppressed:${deliveryId}`);
		await queue.initialize();
		expect(await searchMemory(memoryRoot(directory), "receiptedprivatepostmarker", 10)).toEqual([]);
		const root = memoryRoot(directory);
		for (const path of await corpusEntries(root)) {
			const content = await readFile(join(root, path), "utf8");
			expect(content).not.toContain("receiptedprivatepostmarker");
			expect(content).not.toContain("[SILENT]");
		}
	} finally {
		database.close();
	}
});

test("startup repair revokes expired legacy silent cross-post projections but preserves confirmed posts", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-post-expired-repair-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "post-expired-repair" } as const;
		const originKey = "discord/channel/post-expired-repair";
		const expiredDeliveryId = "gw-po-expired-silent";
		const expiredText = "[SILENT] expiredprivatepostmarker prose";
		const expiredIntentId = deterministicPostMemoryIntentId(expiredDeliveryId);
		const confirmedDeliveryId = "gw-po-confirmed-legacy";
		const confirmedText = "[SILENT] confirmedprivatepostmarker delivered prose";
		const confirmedIntentId = deterministicPostMemoryIntentId(confirmedDeliveryId);
		const seedPost = (tx: WriteTx, deliveryId: string, turnId: string, text: string, intentId: string) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId,
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId,
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here from elsewhere)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
				}),
			});
		};
		database.transaction((tx) => {
			seedPost(tx, expiredDeliveryId, "expired-post-turn", expiredText, expiredIntentId);
			seedPost(tx, confirmedDeliveryId, "confirmed-post-turn", confirmedText, confirmedIntentId);
			database.outbox.confirm(tx, confirmedDeliveryId);
		});
		// Simulate base-era expiry before upgrade: the unattempted row expires while
		// its context row and capture intent still carry the silent prose.
		database.transaction((tx) =>
			database.outbox.expireStale(tx, 24 * 60 * 60 * 1000, Date.now() + 2 * 24 * 60 * 60 * 1000),
		);
		expect(database.outbox.get(expiredDeliveryId)?.state).toBe("expired");
		expect(database.outbox.get(confirmedDeliveryId)?.state).toBe("confirmed");
		expect(database.inbox.contextRowByMessage(originKey, `post/${expiredDeliveryId}`)).toBeDefined();
		const revoked: string[][] = [];
		const delivery = new DeliveryService(database, undefined, (ids) => revoked.push([...ids]));
		delivery.repairSettledPostProjections();
		expect(revoked).toEqual([[expiredDeliveryId]]);
		expect(database.outbox.get(expiredDeliveryId)?.state).toBe("expired");
		expect(database.inbox.contextRowByMessage(originKey, `post/${expiredDeliveryId}`)).toBeUndefined();
		expect(database.inbox.recentContext(originKey, 100, new Date(0).toISOString()).map((row) => row.body)).toEqual([
			confirmedText,
		]);
		const expiredIntent = database.memory.get(expiredIntentId);
		expect(expiredIntent?.state).toBe("quarantined");
		expect(expiredIntent?.quarantine_reason).toContain(`delivery_suppressed:${expiredDeliveryId}`);
		// Confirmed deliveries were really posted; their projections are preserved.
		expect(database.inbox.contextRowByMessage(originKey, `post/${confirmedDeliveryId}`)?.body).toBe(confirmedText);
		expect(database.memory.get(confirmedIntentId)?.state).toBe("queued");
		const queue = new MemoryClosureQueue(database, directory);
		await queue.initialize();
		expect(await searchMemory(memoryRoot(directory), "expiredprivatepostmarker", 10)).toEqual([]);
		const root = memoryRoot(directory);
		for (const path of await corpusEntries(root)) {
			const content = await readFile(join(root, path), "utf8");
			expect(content).not.toContain("expiredprivatepostmarker");
		}
	} finally {
		database.close();
	}
});

test("replay repairs stale post projections whose persisted payload was already sanitized", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-post-upgrade-repair-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "post-upgrade-repair" } as const;
		const originKey = "discord/channel/post-upgrade-repair";
		const sanitized = "MEDIA:/tmp/report.txt";
		const receiptedDeliveryId = "gw-po-already-sanitized-receipted";
		const receiptedText = "[SILENT] upgradereceiptedprivatepostmarker note\nMEDIA:/tmp/report.txt";
		const receiptedIntentId = deterministicPostMemoryIntentId(receiptedDeliveryId);
		const seedPost = (
			tx: WriteTx,
			deliveryId: string,
			turnId: string,
			text: string,
			intentId: string,
			embedDeliveryId = true,
		) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId,
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId,
					origin,
					role: "assistant",
					text: sanitized,
					final: false,
				}),
			});
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here from elsewhere)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
					...(embedDeliveryId ? { deliveryId } : {}),
				}),
			});
		};
		database.transaction((tx) =>
			seedPost(tx, receiptedDeliveryId, "upgrade-receipted-turn", receiptedText, receiptedIntentId),
		);
		const queue = new MemoryClosureQueue(database, directory);
		await queue.initialize();
		expect(database.memory.get(receiptedIntentId)?.state).toBe("receipted");
		expect(await searchMemory(memoryRoot(directory), "upgradereceiptedprivatepostmarker", 10)).not.toEqual([]);
		const queuedDeliveryId = "gw-po-already-sanitized-queued";
		const queuedText = "[SILENT] upgradequeuedprivatepostmarker note\nMEDIA:/tmp/report.txt";
		const queuedIntentId = crypto.randomUUID();
		database.transaction((tx) =>
			seedPost(tx, queuedDeliveryId, "upgrade-queued-turn", queuedText, queuedIntentId, false),
		);
		const revoked: string[][] = [];
		const delivery = new DeliveryService(database, undefined, (ids) => revoked.push([...ids]));
		const swept = delivery.sweep(Date.now(), false, true);
		expect(swept.payloads.map((payload) => payload.text)).toEqual([sanitized, sanitized]);
		expect(database.inbox.contextRowByMessage(originKey, `post/${receiptedDeliveryId}`)?.body).toBe(sanitized);
		expect(database.inbox.contextRowByMessage(originKey, `post/${queuedDeliveryId}`)?.body).toBe(sanitized);
		const recent = database.inbox.recentContext(originKey, 100, new Date(0).toISOString());
		expect(recent.map((row) => row.body)).toEqual([sanitized, sanitized]);
		expect(recent.some((row) => row.body.includes("privatepostmarker"))).toBe(false);
		expect(database.memory.get(receiptedIntentId)?.state).toBe("quarantined");
		const queuedIntent = database.memory.get(queuedIntentId);
		expect(queuedIntent?.state).toBe("quarantined");
		expect(queuedIntent?.quarantine_reason).toContain(`delivery_suppressed:${queuedDeliveryId}`);
		expect(JSON.parse(queuedIntent?.payload_json ?? "null")).toMatchObject({ deliveryId: queuedDeliveryId });
		expect(revoked).toHaveLength(1);
		expect(revoked[0]?.slice().sort()).toEqual([queuedDeliveryId, receiptedDeliveryId].sort());
		await queue.initialize();
		expect(await searchMemory(memoryRoot(directory), "upgradereceiptedprivatepostmarker", 10)).toEqual([]);
		expect(await searchMemory(memoryRoot(directory), "upgradequeuedprivatepostmarker", 10)).toEqual([]);
		const secondRevoked: string[][] = [];
		new DeliveryService(database, undefined, (ids) => secondRevoked.push([...ids])).sweep(Date.now(), false, true);
		expect(secondRevoked).toEqual([]);
		const root = memoryRoot(directory);
		for (const path of await corpusEntries(root)) {
			const content = await readFile(join(root, path), "utf8");
			expect(content).not.toContain("upgradereceiptedprivatepostmarker");
			expect(content).not.toContain("upgradequeuedprivatepostmarker");
		}
	} finally {
		database.close();
	}
});

test("sweep repairs a settled sanitized post with a redacted stale context and legacy capture", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-post-settled-repair-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "post-settled-repair" } as const;
		const originKey = "discord/channel/post-settled-repair";
		const deliveryId = "gw-po-settled-sanitized";
		const rawText = "[SILENT] redactedsecret settledprivatepostmarker note\nMEDIA:/tmp/report.txt";
		const sanitized = "MEDIA:/tmp/report.txt";
		const redact = (text: string) => text.replace("redactedsecret", "[REDACTED]");
		const intentId = crypto.randomUUID();
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "settled-repair-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "settled-repair-turn",
					origin,
					role: "assistant",
					text: sanitized,
					final: false,
				}),
			});
			database.outbox.confirm(tx, deliveryId);
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here from elsewhere)",
				body: redact(rawText),
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: rawText,
				}),
			});
		});
		const queue = new MemoryClosureQueue(database, directory);
		await queue.initialize();
		expect(database.outbox.get(deliveryId)?.state).toBe("confirmed");
		expect(database.memory.get(intentId)?.state).toBe("receipted");
		expect(await searchMemory(memoryRoot(directory), "settledprivatepostmarker", 10)).not.toEqual([]);
		const revoked: string[][] = [];
		const delivery = new DeliveryService(database, redact, (ids) => revoked.push([...ids]));
		expect(delivery.sweep(Date.now(), false, true).payloads).toHaveLength(0);
		expect(revoked).toEqual([[deliveryId]]);
		expect(database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`)?.body).toBe(sanitized);
		expect(database.inbox.recentContext(originKey, 100, new Date(0).toISOString()).map((row) => row.body)).toEqual([
			sanitized,
		]);
		const intent = database.memory.get(intentId);
		expect(intent?.state).toBe("quarantined");
		expect(intent?.quarantine_reason).toContain(`delivery_suppressed:${deliveryId}`);
		expect(JSON.parse(intent?.payload_json ?? "null")).toMatchObject({ deliveryId });
		await queue.initialize();
		expect(await searchMemory(memoryRoot(directory), "settledprivatepostmarker", 10)).toEqual([]);
		const secondRevoked: string[][] = [];
		new DeliveryService(database, redact, (ids) => secondRevoked.push([...ids])).sweep(Date.now(), false, true);
		expect(secondRevoked).toEqual([]);
		const root = memoryRoot(directory);
		for (const path of await corpusEntries(root)) {
			const content = await readFile(join(root, path), "utf8");
			expect(content).not.toContain("settledprivatepostmarker");
		}
	} finally {
		database.close();
	}
});

test("projection repair leaves a delivered post's refined context and ordinary captures alone", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-post-healthy-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "slack", kind: "channel", conversationId: "post-healthy" } as const;
		const originKey = "slack/channel/post-healthy";
		const deliveryId = "gw-po-healthy";
		const text = "build finished";
		const refined = "build finished (as rendered by the adapter)";
		const captures = {
			[deterministicPostMemoryIntentId(deliveryId)]: "build finished, first wording",
			unlinked: refined,
		};
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "healthy-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "healthy-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.outbox.confirm(tx, deliveryId);
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you",
				body: refined,
			});
			for (const [id, replyText] of Object.entries(captures))
				database.memory.createIntent(tx, {
					id,
					kind: "daily_capture",
					payloadJson: JSON.stringify({
						kind: "daily_capture",
						originRefJson: JSON.stringify(origin),
						userText: "(posted here from elsewhere)",
						replyText,
					}),
				});
		});
		const revoked: string[][] = [];
		new DeliveryService(database, undefined, (ids) => revoked.push([...ids])).sweep(Date.now(), false, true);
		expect(revoked).toEqual([]);
		expect(database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`)?.body).toBe(refined);
		for (const id of Object.keys(captures)) expect(database.memory.get(id)?.state).toBe("queued");
	} finally {
		database.close();
	}
});

test("legacy silent summon-mirror suppression quarantines a base-format random-ID open capture", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-mirror-random-open-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "mirror-random-open-target" } as const;
		const originKey = "discord/channel/mirror-random-open-target";
		const deliveryId = "gw-sm-legacy-random-open";
		const text = "[SILENT] openrandommirrormarker prose";
		const intentId = crypto.randomUUID();
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "legacy-mirror-open-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "legacy-mirror-open-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here from discord thread 111)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from discord thread 111)",
					replyText: text,
				}),
			});
		});
		expect(new DeliveryService(database).sweep(Date.now(), false, true).payloads).toHaveLength(0);
		expect(database.outbox.get(deliveryId)?.state).toBe("expired");
		expect(database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`)).toBeUndefined();
		const intent = database.memory.get(intentId);
		expect(intent?.state).toBe("quarantined");
		expect(intent?.quarantine_reason).toContain(`delivery_suppressed:${deliveryId}`);
		expect(JSON.parse(intent!.payload_json)).toMatchObject({ deliveryId });
		const queue = new MemoryClosureQueue(database, directory);
		await queue.initialize();
		expect(await searchMemory(memoryRoot(directory), "openrandommirrormarker", 10)).toEqual([]);
		const root = memoryRoot(directory);
		for (const path of await corpusEntries(root)) {
			const content = await readFile(join(root, path), "utf8");
			expect(content).not.toContain(text);
		}
	} finally {
		database.close();
	}
});

test("legacy silent summon-mirror suppression purges a base-format random-ID receipted capture", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-mirror-random-receipted-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "mirror-random-receipted-target" } as const;
		const originKey = "discord/channel/mirror-random-receipted-target";
		const deliveryId = "gw-sm-legacy-random-receipted";
		const text = "[SILENT] receiptedrandommirrormarker prose";
		const intentId = crypto.randomUUID();
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "legacy-mirror-receipted-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "legacy-mirror-receipted-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here from discord thread 111)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from discord thread 111)",
					replyText: text,
				}),
			});
		});
		const queue = new MemoryClosureQueue(database, directory);
		await queue.initialize();
		expect(database.memory.get(intentId)?.state).toBe("receipted");
		expect(await searchMemory(memoryRoot(directory), "receiptedrandommirrormarker", 10)).not.toEqual([]);
		expect(new DeliveryService(database).sweep(Date.now(), false, true).payloads).toHaveLength(0);
		expect(database.outbox.get(deliveryId)?.state).toBe("expired");
		expect(database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`)).toBeUndefined();
		const intent = database.memory.get(intentId);
		expect(intent?.state).toBe("quarantined");
		expect(intent?.quarantine_reason).toContain(`delivery_suppressed:${deliveryId}`);
		expect(JSON.parse(intent!.payload_json)).toMatchObject({ deliveryId });
		await queue.initialize();
		expect(await searchMemory(memoryRoot(directory), "receiptedrandommirrormarker", 10)).toEqual([]);
		const root = memoryRoot(directory);
		for (const path of await corpusEntries(root)) {
			const content = await readFile(join(root, path), "utf8");
			expect(content).not.toContain(text);
		}
	} finally {
		database.close();
	}
});

test("batched closure does not let suppression during commit overwrite quarantine", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-batch-suppress-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "batch-suppress-target" } as const;
		const originKey = "discord/channel/batch-suppress-target";
		const deliveryId = "gw-po-batch-suppress";
		const text = "[SILENT] batchsuppressedprivatepostmarker prose";
		const postIntentId = deterministicPostMemoryIntentId(deliveryId);
		const otherIntentId = crypto.randomUUID();
		let suppressOnCommit = false;
		class BatchCommitWriter extends CorpusWriter {
			override async commit(
				message: string,
				trailer?: string,
				options?: { readonly allowEmpty?: boolean },
			): Promise<string | undefined> {
				const sha = await super.commit(message, trailer, options);
				if (sha !== undefined && suppressOnCommit) {
					suppressOnCommit = false;
					new DeliveryService(database).sweep(Date.now(), false, true);
				}
				return sha;
			}
		}
		class BatchSuppressionQueue extends MemoryClosureQueue {
			override getWriter(root: string): CorpusWriter {
				return new BatchCommitWriter(root);
			}
		}
		const queue = new BatchSuppressionQueue(database, directory, { maxBatchSize: 4 });
		await queue.initialize();
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "batch-suppress-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "batch-suppress-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.memory.createIntent(tx, {
				id: postIntentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
					deliveryId,
				}),
			});
			database.memory.createIntent(tx, {
				id: otherIntentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "owner",
					replyText: "visiblebatchcapturemarker prose",
				}),
			});
		});
		suppressOnCommit = true;
		queue.enqueueExistingId(otherIntentId);
		queue.enqueueExistingId(postIntentId);
		await queue.drain();
		const suppressed = database.memory.get(postIntentId);
		expect(suppressed?.state).toBe("quarantined");
		expect(suppressed?.quarantine_reason).toContain(`delivery_suppressed:${deliveryId}`);
		expect(suppressed?.quarantine_reason?.endsWith(":revoked")).toBe(true);
		expect(database.memory.get(otherIntentId)?.state).toBe("receipted");
		expect(await searchMemory(memoryRoot(directory), "batchsuppressedprivatepostmarker", 10)).toEqual([]);
		expect(await searchMemory(memoryRoot(directory), "visiblebatchcapturemarker", 10)).not.toEqual([]);
		const root = memoryRoot(directory);
		for (const path of await corpusEntries(root)) {
			const content = await readFile(join(root, path), "utf8");
			expect(content).not.toContain("batchsuppressedprivatepostmarker");
		}
	} finally {
		database.close();
	}
});

test("ambiguous legacy silent-suppression preserves every matching unlinked capture", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-ambiguous-legacy-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "ambiguous-legacy-target" } as const;
		const text = "[SILENT] ambiguouslegacyprivatepostmarker prose";
		const payloadJson = JSON.stringify({
			kind: "daily_capture",
			originRefJson: JSON.stringify(origin),
			userText: "(posted here from elsewhere)",
			replyText: text,
		});
		const linked = database.transaction((tx) => {
			for (const id of ["legacy-ambiguous-a", "legacy-ambiguous-b"])
				database.memory.createIntent(tx, { id, kind: "daily_capture", payloadJson });
			return database.memory.suppressDeliveryCaptures(tx, {
				deliveryId: "gw-po-ambiguous-legacy",
				primaryIntentId: "missing-primary",
				originKey: "discord/channel/ambiguous-legacy-target",
				text,
			});
		});
		expect(linked).toEqual([]);
		for (const id of ["legacy-ambiguous-a", "legacy-ambiguous-b"]) {
			const row = database.memory.get(id);
			expect(row?.state).toBe("queued");
			expect(row?.quarantine_reason).toBeNull();
			expect(JSON.parse(row?.payload_json ?? "{}")).not.toHaveProperty("deliveryId");
		}
	} finally {
		database.close();
	}
});

test("ambiguous legacy capture reconciliation preserves every unlinked candidate", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-ambiguous-reconcile-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "ambiguous-reconcile-target" } as const;
		const text = "[SILENT] ambiguousreconcileprivatepostmarker prose";
		const payloadJson = JSON.stringify({
			kind: "daily_capture",
			originRefJson: JSON.stringify(origin),
			userText: "(posted here from elsewhere)",
			replyText: text,
		});
		database.transaction((tx) => {
			for (const id of ["legacy-reconcile-a", "legacy-reconcile-b"])
				database.memory.createIntent(tx, { id, kind: "daily_capture", payloadJson });
		});
		const input = {
			deliveryId: "gw-po-ambiguous-reconcile",
			primaryIntentId: "missing-primary",
			originKey: "discord/channel/ambiguous-reconcile-target",
			captures: database.memory.postCaptures(),
			isStale: () => true,
			matchesPost: () => true,
		};
		expect(database.memory.deliveryCapturesNeedReconciliation(input)).toBe(false);
		expect(database.transaction((tx) => database.memory.reconcileDeliveryCaptures(tx, input))).toBe(false);
		for (const id of ["legacy-reconcile-a", "legacy-reconcile-b"]) {
			const row = database.memory.get(id);
			expect(row?.state).toBe("queued");
			expect(row?.quarantine_reason).toBeNull();
			expect(JSON.parse(row?.payload_json ?? "{}")).not.toHaveProperty("deliveryId");
		}
	} finally {
		database.close();
	}
});

test("suppressing a post with its own capture leaves an identical unlinked capture alone", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-post-own-capture-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const text = "[SILENT] identical prose";
		const payloadJson = JSON.stringify({
			kind: "daily_capture",
			originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "identical-target" }),
			userText: "(posted here from discord thread 111)",
			replyText: text,
		});
		const linked = database.transaction((tx) => {
			for (const id of ["own-capture", "other-capture"])
				database.memory.createIntent(tx, { id, kind: "daily_capture", payloadJson });
			return database.memory.suppressDeliveryCaptures(tx, {
				deliveryId: "gw-xp-identical",
				primaryIntentId: "own-capture",
				originKey: "discord/channel/identical-target",
				text,
			});
		});
		expect(linked).toEqual(["own-capture"]);
		expect(database.memory.get("own-capture")?.state).toBe("quarantined");
		expect(database.memory.get("other-capture")?.state).toBe("queued");
	} finally {
		database.close();
	}
});

test("legacy ambiguous silent cross-post suppression stops retries but preserves projections", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-post-written-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "post-written-target" } as const;
		const originKey = "discord/channel/post-written-target";
		const root = await initializeMemory(directory);
		const writtenId = "gw-po-written-silent";
		const ambiguousId = "gw-ph-ambiguous-silent";
		const writtenText = "[SILENT] writtenprivatepostmarker prose";
		const ambiguousText = "[SILENT] ambiguousprivatepostmarker prose";
		const createdAt = new Date().toISOString();
		await appendDaily(
			root,
			JSON.stringify(origin),
			"(posted here from elsewhere)",
			writtenText,
			deterministicPostMemoryIntentId(writtenId),
			createdAt,
		);
		await appendDaily(root, JSON.stringify(origin), "user", "keep visible memory", "keep-capture", createdAt);
		database.transaction((tx) => {
			for (const [deliveryId, text] of [
				[writtenId, writtenText],
				[ambiguousId, ambiguousText],
			] as const) {
				database.outbox.create(tx, {
					deliveryId,
					turnId: "legacy-written-turn",
					originKey,
					payloadJson: JSON.stringify({
						deliveryId,
						turnId: "legacy-written-turn",
						origin,
						role: "assistant",
						text,
						final: false,
					}),
				});
				database.inbox.contextRecord(tx, {
					messageId: `post/${deliveryId}`,
					originKey,
					authorName: "you (posted here)",
					body: text,
				});
				const intentId = deterministicPostMemoryIntentId(deliveryId);
				database.memory.createIntent(tx, {
					id: intentId,
					kind: "daily_capture",
					payloadJson: JSON.stringify({
						kind: "daily_capture",
						originRefJson: JSON.stringify(origin),
						userText: "(posted here from elsewhere)",
						replyText: text,
					}),
				});
				database.memory.update(tx, intentId, "written");
			}
			database.outbox.markInflight(tx, writtenId);
			database.outbox.fail(tx, ambiguousId, true, "ambiguous");
		});
		expect(await searchMemory(root, "writtenprivatepostmarker", 10)).not.toEqual([]);
		const revoked: string[][] = [];
		const delivery = new DeliveryService(database, undefined, (ids) => revoked.push([...ids]));
		expect(delivery.sweep(Date.now(), true, true).payloads).toHaveLength(0);
		expect(database.outbox.get(writtenId)?.state).toBe("expired");
		expect(database.outbox.get(ambiguousId)?.state).toBe("expired");
		// Handoff may already have reached the platform: keep the uncertain context
		// and memory projections while stopping retries.
		expect(database.inbox.contextRowByMessage(originKey, `post/${writtenId}`)?.body).toBe(writtenText);
		expect(database.inbox.contextRowByMessage(originKey, `post/${ambiguousId}`)?.body).toBe(ambiguousText);
		expect(database.memory.get(deterministicPostMemoryIntentId(writtenId))?.state).toBe("written");
		expect(database.memory.get(deterministicPostMemoryIntentId(ambiguousId))?.state).toBe("written");
		expect(revoked).toEqual([]);
		const queue = new MemoryClosureQueue(database, directory);
		await queue.initialize();
		expect(await searchMemory(root, "writtenprivatepostmarker", 10)).not.toEqual([]);
		expect(await searchMemory(root, "keep", 10)).not.toEqual([]);
	} finally {
		database.close();
	}
});

test("startup repair preserves expired handed-off legacy silent post projections", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-expired-handed-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "expired-handed-target" } as const;
		const originKey = "discord/channel/expired-handed-target";
		const deliveryId = "gw-po-expired-handed-silent";
		const text = "[SILENT] expiredhandedprivatepostmarker prose";
		const intentId = deterministicPostMemoryIntentId(deliveryId);
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "expired-handed-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "expired-handed-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.outbox.markInflight(tx, deliveryId);
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
				}),
			});
		});
		database.transaction((tx) =>
			database.outbox.expireStale(tx, 24 * 60 * 60 * 1000, Date.now() + 2 * 24 * 60 * 60 * 1000),
		);
		expect(database.outbox.get(deliveryId)?.state).toBe("expired");
		const revoked: string[][] = [];
		new DeliveryService(database, undefined, (ids) => revoked.push([...ids])).repairSettledPostProjections();
		expect(revoked).toEqual([]);
		expect(database.outbox.get(deliveryId)?.state).toBe("expired");
		expect(database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`)?.body).toBe(text);
		expect(database.memory.get(intentId)?.state).toBe("queued");
	} finally {
		database.close();
	}
});

test("replay preserves projections for a handed-off legacy mixed silent post", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-mixed-inflight-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "mixed-inflight-target" } as const;
		const originKey = "discord/channel/mixed-inflight-target";
		const deliveryId = "gw-po-mixed-inflight";
		const text = "[SILENT] mixedinflightprivatepostmarker note\nMEDIA:/tmp/report.txt";
		const sanitized = "MEDIA:/tmp/report.txt";
		const intentId = deterministicPostMemoryIntentId(deliveryId);
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "mixed-inflight-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "mixed-inflight-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.outbox.markInflight(tx, deliveryId);
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
				}),
			});
		});
		const revoked: string[][] = [];
		const delivery = new DeliveryService(database, undefined, (ids) => revoked.push([...ids]));
		const swept = delivery.sweep(Date.now(), true, true);
		expect(swept.payloads.map((payload) => payload.text)).toEqual([sanitized]);
		expect(JSON.parse(database.outbox.get(deliveryId)?.payloadJson ?? "null")).toMatchObject({ text: sanitized });
		expect(database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`)?.body).toBe(text);
		expect(database.memory.get(intentId)?.state).toBe("queued");
		expect(revoked).toEqual([]);
	} finally {
		database.close();
	}
});

test("legacy Discord replay caps combined visible and preserved silent MEDIA lines", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-legacy-mixed-media-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "legacy-mixed-media" } as const;
		const visiblePaths = Array.from({ length: 6 }, (_, index) => `/absolute/visible-${index}.txt`);
		const silentPaths = Array.from({ length: 10 }, (_, index) => `/absolute/silent-${index}.txt`);
		const rawText = [
			`visible answer\n${visiblePaths.map((path) => `MEDIA:${path}`).join("\n")}`,
			`[SILENT] legacy note\n${silentPaths.map((path) => `MEDIA:${path}`).join("\n")}`,
		].join("\n[BREAK]\n");
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId: "legacy-mixed-media-delivery",
				turnId: "legacy-mixed-media-turn",
				originKey: "discord/channel/legacy-mixed-media",
				payloadJson: JSON.stringify({
					deliveryId: "legacy-mixed-media-delivery",
					turnId: "legacy-mixed-media-turn",
					origin,
					role: "assistant",
					text: rawText,
					final: false,
				}),
			});
		});
		const delivery = new DeliveryService(database);
		const swept = delivery.sweep(Date.now(), true, true);
		expect(swept.payloads).toHaveLength(1);
		const delivered = swept.payloads[0]!.text;
		expect(delivered.split("\n").filter((line) => line.startsWith("MEDIA:"))).toHaveLength(10);
		expect(delivered).toContain("(file not sent: silent-4.txt - at most 10 files per message)");
		expect(delivered).toContain("(file not sent: silent-9.txt - at most 10 files per message)");
	} finally {
		database.close();
	}
});

test("restart repair preserves projections of an already-sanitized handed-off post", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-already-sanitized-handed-off-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "already-sanitized-handed-off" } as const;
		const originKey = "discord/channel/already-sanitized-handed-off";
		const deliveryId = "gw-po-already-sanitized-handed-off";
		const rawText = "[SILENT] alreadysanitizedprivatepostmarker note\nMEDIA:/tmp/report.txt";
		const sanitized = "MEDIA:/tmp/report.txt";
		const intentId = deterministicPostMemoryIntentId(deliveryId);
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "already-sanitized-handed-off-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "already-sanitized-handed-off-turn",
					origin,
					role: "assistant",
					text: sanitized,
					final: false,
				}),
			});
			database.outbox.markInflight(tx, deliveryId);
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here)",
				body: rawText,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: rawText,
				}),
			});
		});
		const revoked: string[][] = [];
		const delivery = new DeliveryService(database, undefined, (ids) => revoked.push([...ids]));
		delivery.repairSettledPostProjections();
		expect(revoked).toEqual([]);
		expect(database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`)?.body).toBe(rawText);
		expect(database.memory.get(intentId)?.state).toBe("queued");
	} finally {
		database.close();
	}
});

test("legacy Discord replay caps preserved silent MEDIA paths at the adapter limit", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-legacy-many-media-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "legacy-many-media" } as const;
		const paths = Array.from({ length: 11 }, (_, index) => `/absolute/report-${index}.txt`);
		const rawText = `[SILENT] legacy batch\n${paths.map((path) => `MEDIA:${path}`).join("\n")}`;
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId: "legacy-many-media-delivery",
				turnId: "legacy-many-media-turn",
				originKey: "discord/channel/legacy-many-media",
				payloadJson: JSON.stringify({
					deliveryId: "legacy-many-media-delivery",
					turnId: "legacy-many-media-turn",
					origin,
					role: "assistant",
					text: rawText,
					final: false,
				}),
			});
		});
		const delivery = new DeliveryService(database);
		const swept = delivery.sweep(Date.now(), true, true);
		expect(swept.payloads).toHaveLength(1);
		const delivered = swept.payloads[0]!.text;
		expect(delivered.split("\n").filter((line) => line.startsWith("MEDIA:"))).toHaveLength(10);
		expect(delivered).toContain("(file not sent: report-10.txt - at most 10 files per message)");
	} finally {
		database.close();
	}
});

test("restart repair preserves projections of a handed-off post sanitized by an earlier replay", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-mixed-restart-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "mixed-restart-target" } as const;
		const originKey = "discord/channel/mixed-restart-target";
		const deliveryId = "gw-po-mixed-restart";
		const text = "[SILENT] mixedrestartprivatepostmarker note\nMEDIA:/tmp/report.txt";
		const sanitized = "MEDIA:/tmp/report.txt";
		const intentId = deterministicPostMemoryIntentId(deliveryId);
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "mixed-restart-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "mixed-restart-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.outbox.markInflight(tx, deliveryId);
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
				}),
			});
		});
		const firstRevoked: string[][] = [];
		const first = new DeliveryService(database, undefined, (ids) => firstRevoked.push([...ids]));
		expect(first.sweep(Date.now(), true, true).payloads.map((payload) => payload.text)).toEqual([sanitized]);
		expect(database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`)?.body).toBe(text);
		expect(database.memory.get(intentId)?.state).toBe("queued");
		expect(firstRevoked).toEqual([]);
		const restartRevoked: string[][] = [];
		const restarted = new DeliveryService(database, undefined, (ids) => restartRevoked.push([...ids]));
		expect(restarted.sweep(Date.now(), true, true).payloads.map((payload) => payload.text)).toEqual([sanitized]);
		expect(database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`)?.body).toBe(text);
		expect(database.memory.get(intentId)?.state).toBe("queued");
		expect(restartRevoked).toEqual([]);
	} finally {
		database.close();
	}
});

test("legacy silent cross-post suppression purges an already-committed receipted capture", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-post-committed-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "post-committed-target" } as const;
		const originKey = "discord/channel/post-committed-target";
		const deliveryId = "gw-po-committed-silent";
		const text = "[SILENT] committedprivatetoken prose";
		const intentId = deterministicPostMemoryIntentId(deliveryId);
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "legacy-committed-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "legacy-committed-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
				}),
			});
		});
		const queue = new MemoryClosureQueue(database, directory);
		await queue.initialize();
		expect(database.memory.get(intentId)?.state).toBe("receipted");
		expect(await searchMemory(memoryRoot(directory), "committedprivatetoken", 10)).not.toEqual([]);
		expect(new DeliveryService(database).sweep(Date.now(), false, true).payloads).toHaveLength(0);
		expect(database.outbox.get(deliveryId)?.state).toBe("expired");
		expect(database.inbox.contextRowByMessage(originKey, `post/${deliveryId}`)).toBeUndefined();
		await queue.initialize();
		expect(database.memory.get(intentId)?.state).toBe("quarantined");
		expect(await searchMemory(memoryRoot(directory), "committedprivatetoken", 10)).toEqual([]);
		const root = memoryRoot(directory);
		for (const path of await corpusEntries(root)) {
			const content = await readFile(join(root, path), "utf8");
			expect(content).not.toContain(text);
		}
	} finally {
		database.close();
	}
});

test.each([
	"kept",
	"deleted",
])("revocation retries an uncommitted capture removal after a one-time commit failure (daily file %s)", async (dailyFile) => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-revocation-retry-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "revocation-retry-target" } as const;
		const originKey = "discord/channel/revocation-retry-target";
		const deliveryId = "gw-po-revocation-retry";
		const text = "[SILENT] revocationretryprivatepostmarker prose";
		const intentId = deterministicPostMemoryIntentId(deliveryId);
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "revocation-retry-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "revocation-retry-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
				}),
			});
		});
		let failNextCommit = false;
		class OneTimeFailureWriter extends CorpusWriter {
			override async commit(
				message: string,
				trailer?: string,
				options?: { readonly allowEmpty?: boolean },
			): Promise<string | undefined> {
				if (failNextCommit) {
					failNextCommit = false;
					throw new Error("simulated one-time revocation commit failure");
				}
				return await super.commit(message, trailer, options);
			}
		}
		class OneTimeFailureQueue extends MemoryClosureQueue {
			override getWriter(root: string): CorpusWriter {
				return new OneTimeFailureWriter(root);
			}
		}
		const queue = new OneTimeFailureQueue(database, directory);
		await queue.initialize();
		const intent = database.memory.get(intentId);
		expect(intent?.state).toBe("receipted");
		const root = memoryRoot(directory);
		const dailyPath = `${await captureRoot(root)}/${intent!.created_at.slice(0, 10)}.md`;
		const headDaily = () => memoryGit(root, ["show", `HEAD:${dailyPath}`]);
		expect(await headDaily()).toContain("revocationretryprivatepostmarker");
		expect(new DeliveryService(database).sweep(Date.now(), false, true).payloads).toHaveLength(0);
		expect(database.memory.get(intentId)?.state).toBe("quarantined");
		expect(database.memory.get(intentId)?.quarantine_reason).toContain(`delivery_suppressed:${deliveryId}`);
		failNextCommit = true;
		await expect(queue.revokeSuppressedDeliveries()).rejects.toThrow("simulated one-time revocation commit failure");
		expect(database.memory.get(intentId)?.quarantine_reason?.endsWith(":revoked")).toBe(false);
		// The failed attempt stripped the worktree but left the prose committed.
		expect(await headDaily()).toContain("revocationretryprivatepostmarker");
		expect(await readFile(join(root, dailyPath), "utf8")).not.toContain("revocationretryprivatepostmarker");
		// A file gone from both the worktree and the index is no pathspec `git add` accepts.
		if (dailyFile === "deleted") await memoryGit(root, ["rm", "-q", "-f", "--", dailyPath]);
		await queue.revokeSuppressedDeliveries();
		expect(database.memory.get(intentId)?.quarantine_reason?.endsWith(":revoked")).toBe(true);
		if (dailyFile === "deleted")
			expect(await memoryGit(root, ["ls-tree", "-r", "--name-only", "HEAD"])).not.toContain(dailyPath);
		else expect(await headDaily()).not.toContain("revocationretryprivatepostmarker");
		expect(await searchMemory(root, "revocationretryprivatepostmarker", 10)).toEqual([]);
	} finally {
		database.close();
	}
});

test("suppressed capture removal recognizes capture markers in a CRLF daily file", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-crlf-revocation-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const origin = { platform: "discord", kind: "channel", conversationId: "crlf-revocation-target" } as const;
		const originKey = "discord/channel/crlf-revocation-target";
		const deliveryId = "gw-po-crlf-revocation";
		const secret = "crlfrevocationprivatepostmarker";
		const text = `[SILENT] ${secret} prose`;
		const intentId = deterministicPostMemoryIntentId(deliveryId);
		const root = await initializeMemory(directory);
		const now = new Date();
		await appendDaily(root, JSON.stringify(origin), "owner", "keepcrlfmarker visible", "keep-crlf-capture", now, {
			skipMapRegen: true,
		});
		await appendDaily(root, JSON.stringify(origin), "(posted here from elsewhere)", text, intentId, now, {
			skipMapRegen: true,
		});
		const dailyPath = `${await captureRoot(root)}/${now.toISOString().slice(0, 10)}.md`;
		const lf = await readFile(join(root, dailyPath), "utf8");
		await writeFile(join(root, dailyPath), lf.replaceAll("\n", "\r\n"), "utf8");
		const writer = new CorpusWriter(root);
		await writer.stageFiles(dailyPath);
		await writer.commit("write CRLF daily captures");
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "crlf-revocation-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "crlf-revocation-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here from elsewhere)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
				}),
			});
		});
		expect(await memoryGit(root, ["show", `HEAD:${dailyPath}`])).toContain(secret);
		expect(new DeliveryService(database).sweep(Date.now(), false, true).payloads).toHaveLength(0);
		expect(database.memory.get(intentId)?.state).toBe("quarantined");
		const queue = new MemoryClosureQueue(database, directory);
		await queue.revokeSuppressedDeliveries();
		expect(database.memory.get(intentId)?.quarantine_reason?.endsWith(":revoked")).toBe(true);
		const worktree = await readFile(join(root, dailyPath), "utf8");
		const head = await memoryGit(root, ["show", `HEAD:${dailyPath}`]);
		for (const content of [worktree, head]) {
			expect(content).not.toContain(secret);
			expect(content).toContain("keepcrlfmarker");
			// The rewrite keeps the file's CRLF ending style instead of mixing LF.
			expect(content).toContain("\r\n");
			expect(content.replaceAll("\r\n", "")).not.toContain("\n");
		}
		expect(await searchMemory(root, secret, 10)).toEqual([]);
	} finally {
		database.close();
	}
});

test("bootstrap excludes a quarantined capture while its suppressed-capture purge is pending", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-silence-bootstrap-quarantine-"));
	const origin = { platform: "discord", kind: "channel", conversationId: "bootstrap-quarantine" } as const;
	const originKey = "discord/channel/bootstrap-quarantine";
	const deliveryId = "gw-po-bootstrap-quarantine";
	const secret = "pendingpurgeprivatepostmarker";
	const text = `[SILENT] ${secret} prose`;
	const intentId = deterministicPostMemoryIntentId(deliveryId);
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "bootstrap-quarantine": { engagement: "open" } },
	};
	const now = new Date();
	const root = await initializeMemory(directory);
	await appendDaily(root, JSON.stringify(origin), "(posted here from elsewhere)", text, intentId, now);
	await appendDaily(
		root,
		JSON.stringify(origin),
		"owner",
		"keepbootstrapmarker visible",
		"visible-bootstrap-capture",
		now,
	);
	const database = await Store.open(config.dbPath);
	try {
		database.transaction((tx) => {
			database.outbox.create(tx, {
				deliveryId,
				turnId: "bootstrap-quarantine-turn",
				originKey,
				payloadJson: JSON.stringify({
					deliveryId,
					turnId: "bootstrap-quarantine-turn",
					origin,
					role: "assistant",
					text,
					final: false,
				}),
			});
			database.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey,
				authorName: "you (posted here from elsewhere)",
				body: text,
			});
			database.memory.createIntent(tx, {
				id: intentId,
				kind: "daily_capture",
				payloadJson: JSON.stringify({
					kind: "daily_capture",
					originRefJson: JSON.stringify(origin),
					userText: "(posted here from elsewhere)",
					replyText: text,
					deliveryId,
				}),
			});
		});
		expect(new DeliveryService(database).sweep(Date.now(), false, true).payloads).toHaveLength(0);
		expect(database.memory.get(intentId)?.state).toBe("quarantined");
		// The revocation purge has not run yet: the raw daily file still carries the capture.
		const dailyPath = join(root, await captureRoot(root), `${now.toISOString().slice(0, 10)}.md`);
		expect(await readFile(dailyPath, "utf8")).toContain(secret);
		expect((await buildSessionBootstrap({ home: directory, origin, epoch: 1, config, now })).text).toContain(secret);
		// A capture quarantined by a failed commit is still valid memory and stays readable.
		database.transaction((tx) => {
			database.memory.createIntent(tx, { id: "visible-bootstrap-capture", kind: "daily_capture", payloadJson: "{}" });
			database.memory.quarantine(tx, "visible-bootstrap-capture", "git commit failed");
		});
		const excluded = database.memory.suppressedCaptureIntentIds();
		expect(excluded.has(intentId)).toBe(true);
		const bootstrap = await buildSessionBootstrap({
			home: directory,
			origin,
			epoch: 2,
			config,
			now,
			excludedCaptureIntentIds: excluded,
		});
		expect(bootstrap.text).not.toContain(secret);
		expect(bootstrap.text).toContain("keepbootstrapmarker");
	} finally {
		database.close();
	}
});

test("server prompt bootstrap excludes a quarantined capture while startup purge is pending", async () => {
	const origin = { platform: "discord", kind: "channel", conversationId: "chan-1" } as const;
	const originKey = "discord/channel/chan-1";
	const deliveryId = "gw-po-pending-startup-bootstrap";
	const intentId = deterministicPostMemoryIntentId(deliveryId);
	const secret = "pendingstartuppurgeprivate";
	const text = `[SILENT] ${secret} prose`;
	const originalInitialize = MemoryClosureQueue.prototype.initialize;
	const originalRevoke = MemoryClosureQueue.prototype.revokeSuppressedDeliveries;
	let calls = 0;
	let releasePending: (() => void) | undefined;
	const pending = new Promise<never>((resolve) => {
		releasePending = () => resolve(undefined as never);
	});
	MemoryClosureQueue.prototype.initialize = function () {
		calls++;
		if (calls === 1) return pending;
		return originalInitialize.call(this);
	};
	MemoryClosureQueue.prototype.revokeSuppressedDeliveries = () => pending;
	try {
		let memoryDailyPath = "";
		const { sessionPort } = await openChannelGateway("[SILENT]", origin, async (database) => {
			const root = await initializeMemory(directory);
			const now = Date.now();
			await appendDaily(root, JSON.stringify(origin), "(posted here from elsewhere)", text, intentId, new Date(now));
			await appendDaily(
				root,
				JSON.stringify(origin),
				"owner",
				"keepserverbootstrapmarker visible",
				"visible-server-bootstrap",
				new Date(now),
			);
			database.transaction((tx) => {
				database.outbox.create(tx, {
					deliveryId,
					turnId: "pending-startup-bootstrap-turn",
					originKey,
					payloadJson: JSON.stringify({
						deliveryId,
						turnId: "pending-startup-bootstrap-turn",
						origin,
						role: "assistant",
						text,
						final: false,
					}),
				});
				database.inbox.contextRecord(tx, {
					messageId: `post/${deliveryId}`,
					originKey,
					authorName: "you (posted here from elsewhere)",
					body: text,
				});
				database.memory.createIntent(tx, {
					id: intentId,
					kind: "daily_capture",
					payloadJson: JSON.stringify({
						kind: "daily_capture",
						originRefJson: JSON.stringify(origin),
						userText: "(posted here from elsewhere)",
						replyText: text,
						deliveryId,
					}),
				});
			});
			expect(new DeliveryService(database).sweep(Date.now(), false, true).payloads).toHaveLength(0);
			expect(database.memory.get(intentId)?.state).toBe("quarantined");
			memoryDailyPath = join(root, await captureRoot(root), `${new Date(now).toISOString().slice(0, 10)}.md`);
			expect(await readFile(memoryDailyPath, "utf8")).toContain(secret);
		});
		const preamble = sessionPort.sends[0]?.systemPreamble ?? "";
		expect(calls).toBe(1);
		expect(preamble).not.toContain(secret);
		expect(preamble).toContain("keepserverbootstrapmarker");
		expect(await readFile(memoryDailyPath, "utf8")).toContain(secret);
	} finally {
		MemoryClosureQueue.prototype.initialize = originalInitialize;
		MemoryClosureQueue.prototype.revokeSuppressedDeliveries = originalRevoke;
		releasePending?.();
	}
});
