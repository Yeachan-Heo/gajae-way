import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	eventTypeOrigin,
	type MonitorPublication,
	monitorSessionOrigin,
	type OriginRef,
	originKey,
} from "@gajae-gateway/protocol";
import { maybeCreateThreadOnMention, settleDiscordDelivery, UnnamedThreads } from "../../adapter-discord/src/main";
import { discordMessageOrigin } from "../../adapter-discord/src/origin";
import type { GatewayConfig } from "../src/config";
import { handoffMessageId } from "../src/server/handoff";
import {
	languageRewriteDirectiveMetaKey,
	languageRewriteHeldMetaKey,
	languageRewritePrompt,
} from "../src/server/language-guard";
import { EN_CATALOG, KO_CATALOG } from "../src/server/localization";
import { type GatewayServer, startUnixServer, sweepIdleSessions } from "../src/server/server";
import { Store } from "../src/store";
import { resolveLaneReportOrigin, workAttemptDeliveryId } from "../src/store/groups/work";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

const rootOrigin: OriginRef = { platform: "discord", kind: "channel", conversationId: "parent-channel" };
const rootKey = originKey(rootOrigin);
const fixtures: Array<{
	home: string;
	server: GatewayServer;
	database: Store;
	port: ScriptedSessionPort;
	client: Awaited<ReturnType<typeof connect>>;
	config: GatewayConfig;
}> = [];

afterEach(async () => {
	for (const fixture of fixtures.splice(0).reverse()) {
		fixture.client.close();
		await fixture.server.stop();
	}
});

async function eventually<T>(
	read: () => T | Promise<T>,
	accept: (value: T) => boolean,
	label: string,
	attempts = 600,
): Promise<T> {
	for (let attempt = 0; attempt < attempts; attempt++) {
		const value = await read();
		if (accept(value)) return value;
		await Bun.sleep(5);
	}
	throw new Error(`timed out waiting for ${label}`);
}

async function connect(socketPath: string) {
	const frames: any[] = [];
	let buffered = Buffer.alloc(0);
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			data(_socket, data) {
				buffered = Buffer.concat([buffered, Buffer.from(data)]);
				let newline = buffered.indexOf(10);
				while (newline >= 0) {
					const line = buffered.subarray(0, newline).toString("utf8");
					buffered = buffered.subarray(newline + 1);
					if (line) frames.push(JSON.parse(line));
					newline = buffered.indexOf(10);
				}
			},
		},
	});
	const client: {
		frames: any[];
		send(frame: unknown): void;
		close(): void;
		request(verb: string, params: unknown): Promise<any>;
	} = {
		frames,
		send: (frame: unknown) => socket.write(`${JSON.stringify(frame)}\n`),
		close: () => socket.end(),
		async request(verb: string, params: unknown): Promise<any> {
			const id = crypto.randomUUID();
			client.send({ v: "0.1", type: "request", id, verb, params });
			return await eventually<any>(() => frames.find((frame) => frame.id === id), Boolean, `${verb} response`);
		},
	};
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	await eventually(
		() => frames,
		(value) => value.some((frame) => frame.type === "negotiated"),
		"socket negotiation",
	);
	return client;
}

async function bindPersonaSession(
	f: Awaited<ReturnType<typeof fixture>>,
	key: string,
	sessionId = crypto.randomUUID(),
): Promise<string> {
	const authority = f.database.inspectBrokerAuthority().authority;
	if (!authority) throw new Error("test broker authority missing");
	const recorded = f.database.transaction((tx) =>
		f.database.bindings.recordOwnedBinding(tx, {
			authority,
			sessionId,
			originKey: key,
			epoch: 0,
			repo: join(f.home, "workspace"),
		}),
	);
	if (!recorded) throw new Error("persona fixture binding lost its epoch");
	return sessionId;
}
async function fixture(
	options: {
		readonly ownerTarget?: OriginRef | false;
		readonly allowNested?: boolean;
		readonly channels?: GatewayConfig["channels"];
		readonly handoffTargets?: GatewayConfig["handoffTargets"];
		readonly personaNow?: () => number;
	} = {},
) {
	const home = await mkdtemp(join(tmpdir(), "lane-parent-report-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
		...(options.ownerTarget === false ? {} : { ownerTarget: { origin: options.ownerTarget ?? rootOrigin } }),
		...(options.channels ? { channels: options.channels } : {}),
		...(options.handoffTargets ? { handoffTargets: options.handoffTargets } : {}),
		...(options.allowNested === undefined ? {} : { work: { allowNested: options.allowNested } }),
	};
	const database = await Store.open(config.dbPath);
	const sessions = new Map<string, string>();
	const port = new ScriptedSessionPort({
		onBind: (input) => {
			const bindingKey = `${input.originKey}#${input.epoch}`;
			const known = database.bindings.getSessionRecord(input.originKey);
			const knownSessionId = known?.epoch === input.epoch && known.sessionId ? known.sessionId : undefined;
			const sessionId = sessions.get(bindingKey) ?? knownSessionId ?? crypto.randomUUID();
			sessions.set(bindingKey, sessionId);
			return sessionId;
		},
	});
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	const server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		...(options.personaNow ? { personaNow: options.personaNow } : {}),
		onStop: () => database.close(),
	});
	const client = await connect(config.socketPath);
	const current = { home, server, database, port, client, config };
	fixtures.push(current);
	return current;
}

async function startPersonaTurn(
	f: Awaited<ReturnType<typeof fixture>>,
	origin: OriginRef,
	messageId: string,
	text = "human request",
) {
	const before = f.port.sends.length;
	const response = await f.client.request("chat.send", {
		origin,
		messageId,
		text,
		engagement: { mentioned: true, group: true, authorId: "human-1", authorName: "Alice" },
	});
	expect(response.error).toBeUndefined();
	const sends = await eventually(
		() => f.port.sends,
		(items) => items.length > before,
		"persona send",
	);
	return sends.at(-1)!;
}

async function startLane(f: Awaited<ReturnType<typeof fixture>>, name: string, callerSessionId?: string) {
	const response = await f.client.request("work.start", {
		name,
		text: `work for ${name}`,
		cwd: f.home,
		...(callerSessionId ? { callerSessionId } : {}),
	});
	return response;
}

async function settleLane(f: Awaited<ReturnType<typeof fixture>>, opRef: string, answer = "lane answer") {
	f.port.complete(opRef, answer);
	return await eventually(
		() => f.database.work.workAttemptGet(opRef),
		(runtime) => runtime?.settledAt !== undefined && runtime.settledAt !== null,
		`lane ${opRef} settlement`,
	);
}

async function silencePersona(f: Awaited<ReturnType<typeof fixture>>, opRef: string): Promise<void> {
	f.port.complete(opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(opRef),
		(row) => row?.turn_state === "done",
		`silent persona turn ${opRef}`,
	);
}

function chatMessages(f: Awaited<ReturnType<typeof fixture>>) {
	return f.client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message");
}

for (const [label, origin] of [
	["AC-A discord thread", { platform: "discord", kind: "thread", conversationId: "thread-1", parentId: "channel-1" }],
	["AC-B slack channel", { platform: "slack", kind: "channel", conversationId: "C1" }],
	["AC-B slack thread", { platform: "slack", kind: "thread", conversationId: "C1:1700000000.000001", parentId: "C1" }],
] as const) {
	test(`${label}: lane report becomes an internal turn; persona reply is the only post`, async () => {
		const channels: GatewayConfig["channels"] =
			origin.platform === "discord"
				? { "channel-1": { engagement: "open" as const, audience: "all" as const } }
				: {
						"slack:C1": { engagement: "open" as const, audience: "all" as const },
						"slack:C1:1700000000.000001": { engagement: "open" as const, audience: "all" as const },
					};
		const f = await fixture({ ownerTarget: origin, channels });
		const persona = await startPersonaTurn(f, origin, `${label}-trigger`);
		const lane = await startLane(f, "worker", persona.sessionId);
		expect(lane.error).toBeUndefined();
		const work = lane.result;
		await settleLane(f, work.opRef, "bounded result");
		const reportRow = await eventually(
			() => f.database.inbox.turnRows(persona.opRef),
			(rows) =>
				rows.some(
					(row) =>
						row.source === "lane_report" && row.message_id === f.database.work.workAttemptGet(work.opRef)?.reportId,
				),
			"persona lane-report row",
		);
		const reportId = f.database.work.workAttemptGet(work.opRef)!.reportId;
		expect(reportRow.filter((row) => row.message_id === reportId)).toMatchObject([
			expect.objectContaining({
				source: "lane_report",
				origin_key: originKey(origin),
				turn_role: "steer",
				turn_state: "done",
			}),
		]);
		expect(chatMessages(f)).toHaveLength(0);
		expect(f.port.steers).toHaveLength(1);
		expect(f.port.steers[0]?.text).toContain("Internal report that arrived while you were working");
		expect(f.port.steers[0]?.text).not.toContain("Additional message from the user");
		expect(f.port.sendAttempts.some((send) => send.sessionId === work.sessionId)).toBe(true);
		f.port.complete(persona.opRef, "ack");
		await eventually(
			() => chatMessages(f),
			(messages) => messages.length === 1,
			"persona reply post",
		);
		expect(chatMessages(f).map((frame) => frame.payload.text)).toEqual(["ack"]);
		f.client.close();
	});
}

test("AC-A [SILENT] persona answer posts nothing", async () => {
	const origin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-silent",
		parentId: "channel-silent",
	};
	const f = await fixture({
		ownerTarget: origin,
		channels: { "channel-silent": { engagement: "open", audience: "all" } },
	});
	const persona = await startPersonaTurn(f, origin, "silent-trigger");
	const lane = await startLane(f, "silent-worker", persona.sessionId);
	await settleLane(f, lane.result.opRef, "work done");
	await eventually(
		() => f.database.inbox.turnRows(persona.opRef),
		(rows) => rows.some((row) => row.source === "lane_report"),
		"internal lane report row",
	);
	f.port.complete(persona.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(persona.opRef),
		(row) => row?.turn_state === "done",
		"silent persona turn",
	);
	expect(chatMessages(f)).toHaveLength(0);
});

test("Korean conversation internal lane report carries Korean and rewrites a Japanese reply", async () => {
	const origin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-ko",
		parentId: "channel-ko",
	};
	const f = await fixture({
		ownerTarget: origin,
		channels: { "channel-ko": { engagement: "open" as const, audience: "all" as const } },
	});
	const persona = await startPersonaTurn(f, origin, "ko-human", "안녕하세요. 작업 결과를 알려주세요.");
	f.port.complete(persona.opRef, "알겠습니다. 진행하겠습니다.");
	await eventually(
		() => f.database.inbox.turnRow(persona.opRef),
		(row) => row?.turn_state === "done",
		"Korean human turn",
	);
	await eventually(
		() => chatMessages(f),
		(messages) => messages.length === 1,
		"Korean human reply",
	);

	const lane = await startLane(f, "ko-worker", persona.sessionId);
	await settleLane(f, lane.result.opRef, "bounded result");
	const sends = await eventually(
		() => f.port.sends,
		(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
		"Korean lane report prompt",
	);
	const reportSend = sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
	expect(reportSend.text).toContain("Conversation language: Korean (ko)");
	expect(reportSend.text).toContain("Do not answer in Japanese");

	f.port.complete(reportSend.opRef, "修正内容と判定結果の独立確認も始めました。目安は5〜10分です。");
	await eventually(
		() => f.port.sends,
		(items) => items.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
		"Korean rewrite prompt",
	);
	const rewrite = f.port.sends.find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	expect(rewrite.text).toContain("Conversation language: Korean (ko)");
	expect(chatMessages(f)).toHaveLength(1);
	f.port.complete(rewrite.opRef, "수정 내용과 판정 결과를 확인했고, 5~10분 정도 걸립니다.");
	await eventually(
		() => chatMessages(f),
		(messages) => messages.length === 2,
		"rewritten Korean reply",
	);
	expect(chatMessages(f).map((frame) => frame.payload.text)).toEqual([
		"알겠습니다. 진행하겠습니다.",
		"수정 내용과 판정 결과를 확인했고, 5~10분 정도 걸립니다.",
	]);
	expect(chatMessages(f).some((frame) => /[\u3040-\u30ff]/.test(frame.payload.text))).toBe(false);
});

test("standalone one-kana interim is withheld before a terminal rewrite in a Korean conversation", async () => {
	const origin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-ko-kana-interim",
		parentId: "channel-ko-kana-interim",
	};
	const f = await fixture({
		ownerTarget: origin,
		channels: { "channel-ko-kana-interim": { engagement: "open" as const, audience: "all" as const } },
	});
	const persona = await startPersonaTurn(f, origin, "ko-kana-interim-human", "한국어로 답해 주세요.");
	f.port.emitAssistant(persona.sessionId, "あ", "standalone-kana-interim", persona.opRef);
	await Bun.sleep(30);
	expect(chatMessages(f).some((message) => message.payload.text.includes("あ"))).toBe(false);
	f.port.complete(persona.opRef, "修正内容と判定結果の独立確認も始めました。");
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"terminal Korean rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	expect(chatMessages(f).some((message) => message.payload.text.includes("あ"))).toBe(false);
	f.port.complete(rewrite.opRef, "수정 내용과 판정 결과를 확인했습니다.");
	await eventually(
		() => chatMessages(f),
		(messages) => messages.some((message) => message.payload.text.includes("수정 내용과 판정 결과")),
		"rewritten Korean reply",
	);
	expect(chatMessages(f).some((message) => /[\u3040-\u30ff]/.test(message.payload.text))).toBe(false);
});

test("a language-guard rewrite carries a held interim POST to the retried turn", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-post-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-post-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-rewrite-post-source": { engagement: "open" as const, audience: "all" as const },
			"ko-rewrite-post-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "ko-rewrite-post-target-human",
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "ko-rewrite-post-human", "한국어로 보고해 주세요.");
	f.port.emitAssistant(
		persona.sessionId,
		`[POST:${originKey(target)}] 중간에만 쓴 보고`,
		"rewrite-post-interim",
		persona.opRef,
	);
	await eventually(() => f.database.core.metaGet(`held-posts:${persona.opRef}`), Boolean, "held interim POST");
	f.port.complete(persona.opRef, "修正内容と判定結果の独立確認も始めました。");
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request for terminal language violation",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	expect(f.database.core.metaGet(`held-posts:${persona.opRef}`)).toBeUndefined();
	expect(f.database.core.metaGet(`held-posts:${rewrite.opRef}`)).toBeDefined();
	f.port.complete(rewrite.opRef, "수정 내용을 확인했습니다.");
	await eventually(
		() => f.database.outbox.rows().filter((row) => row.origin_key === originKey(target)),
		(rows) => rows.length === 1,
		"carried held POST delivery",
	);
	await eventually(
		() => f.database.inbox.turnRow(rewrite.opRef),
		(row) => row?.turn_state === "done",
		"rewritten turn settled",
	);
	expect(
		f.database.outbox
			.rows()
			.filter((row) => row.origin_key === originKey(target))
			.map((row) => JSON.parse(row.payload_json).text),
	).toEqual(["중간에만 쓴 보고"]);
	expect(f.database.core.metaGet(`held-posts:${rewrite.opRef}`)).toBeUndefined();
});

test("a failed language-guard rewrite transfer preserves held interim POST for terminal delivery", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-rollback-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-rollback-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-rewrite-rollback-source": { engagement: "open" as const, audience: "all" as const },
			"ko-rewrite-rollback-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	await mkdir(join(f.home, "workspace"), { recursive: true });
	const attachment = join(f.home, "workspace", "rollback-report.txt");
	await writeFile(attachment, "report");
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "ko-rewrite-rollback-target-human",
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "ko-rewrite-rollback-human", "한국어로 보고해 주세요.");
	f.port.emitAssistant(
		persona.sessionId,
		`[POST:${originKey(target)}] 중간에만 쓴 보고`,
		"rewrite-rollback-post",
		persona.opRef,
	);
	await eventually(() => f.database.core.metaGet(`held-posts:${persona.opRef}`), Boolean, "held interim POST");
	// A source held-files key makes the transfer write its target metadata after
	// the held-posts cleanup, where the injected trigger aborts the transaction.
	f.database.core.metaSet(`held-files:${persona.opRef}`, JSON.stringify([attachment]));
	const faults = new Database(join(f.home, "gateway.db"));
	try {
		faults.exec(
			`CREATE TRIGGER block_rewrite_transfer BEFORE INSERT ON meta WHEN NEW.key LIKE 'held-files:%' AND NEW.key <> 'held-files:${persona.opRef}' BEGIN SELECT RAISE(ABORT, 'rewrite transfer blocked'); END;`,
		);
	} finally {
		faults.close();
	}
	f.port.complete(persona.opRef, "修正内容と判定結果の独立確認も始めました。");
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "ko-rewrite-rollback-source" &&
					message.payload.text.includes("[언어 가드]"),
			),
		"withheld notice after failed rewrite transfer",
	);
	await eventually(
		() => f.database.outbox.rows().filter((row) => row.origin_key === originKey(target)),
		(rows) => rows.length === 1,
		"preserved held POST delivery",
	);
	expect(
		f.database.outbox
			.rows()
			.filter((row) => row.origin_key === originKey(target))
			.map((row) => JSON.parse(row.payload_json).text),
	).toEqual(["중간에만 쓴 보고"]);
	expect(f.port.sends.filter((send) => send.text.includes("Rewrite that reply now in Korean only"))).toHaveLength(0);
});

test("a language-guard rewrite carries held files and refused local output to the retried turn", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C1" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "slack:C1": { engagement: "open" as const, audience: "all" as const } },
	});
	await mkdir(join(f.home, "workspace"), { recursive: true });
	const attachment = join(f.home, "workspace", "rewrite-report.txt");
	await writeFile(attachment, "report");
	const persona = await startPersonaTurn(f, origin, "slack-ko-rewrite-human", "한국어로 보고해 주세요.");
	const heldFrame = `[POST:slack/channel/unlisted] 거부된 로컬 출력\n[BREAK]\nMEDIA:${attachment}`;
	f.port.emitAssistant(persona.sessionId, heldFrame, "rewrite-file-local-1", persona.opRef);
	f.port.emitAssistant(persona.sessionId, heldFrame, "rewrite-file-local-2", persona.opRef);
	await eventually(() => f.database.core.metaGet(`held-files:${persona.opRef}`), Boolean, "held file");
	await eventually(() => f.database.core.metaGet(`held-local:${persona.opRef}`), Boolean, "held refused local output");
	f.port.complete(persona.opRef, "修正内容と判定結果の独立確認も始めました。");
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request for terminal language violation",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	expect(f.database.core.metaGet(`held-files:${persona.opRef}`)).toBeUndefined();
	expect(f.database.core.metaGet(`held-local:${persona.opRef}`)).toBeUndefined();
	expect(JSON.parse(f.database.core.metaGet(`held-files:${rewrite.opRef}`) ?? "[]")).toEqual([attachment]);
	expect(JSON.parse(f.database.core.metaGet(`held-local:${rewrite.opRef}`) ?? "[]")).toHaveLength(1);
	f.port.complete(rewrite.opRef, "수정 내용을 확인했습니다.");
	await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C1"),
		(messages) =>
			messages.some((message) => message.payload.file) &&
			messages.some((message) => message.payload.text?.includes("거부된 로컬 출력")),
		"carried held file and local output delivery",
	);
	const uploads = chatMessages(f).filter((message) => message.payload.file);
	expect(uploads).toHaveLength(1);
	expect(uploads[0]!.payload.file).toMatchObject({ path: await realpath(attachment), name: "rewrite-report.txt" });
	expect(f.database.core.metaGet(`held-files:${rewrite.opRef}`)).toBeUndefined();
	expect(f.database.core.metaGet(`held-local:${rewrite.opRef}`)).toBeUndefined();
});

test("a language-guard rewrite carries held native MEDIA to the retried turn", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-media-source" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "ko-rewrite-media-source": { engagement: "open" as const, audience: "all" as const } },
	});
	await mkdir(join(f.home, "workspace"), { recursive: true });
	const attachment = join(f.home, "workspace", "rewrite-media.txt");
	await writeFile(attachment, "report");
	const persona = await startPersonaTurn(f, origin, "ko-rewrite-media-human", "한국어로 보고해 주세요.");
	f.port.emitAssistant(persona.sessionId, `MEDIA:${attachment}`, "rewrite-media-interim", persona.opRef);
	await eventually(() => f.database.core.metaGet(`held-media:${persona.opRef}`), Boolean, "held native MEDIA");
	f.port.complete(persona.opRef, "修正内容と判定結果の独立確認も始めました。");
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request for terminal language violation",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	expect(f.database.core.metaGet(`held-media:${persona.opRef}`)).toBeUndefined();
	expect(JSON.parse(f.database.core.metaGet(`held-media:${rewrite.opRef}`) ?? "[]")).toEqual([attachment]);
	f.port.complete(rewrite.opRef, "수정 내용을 확인했습니다.");
	await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "ko-rewrite-media-source"),
		(messages) =>
			messages.some(
				(message) => typeof message.payload.text === "string" && message.payload.text.includes(`MEDIA:${attachment}`),
			),
		"carried held native MEDIA delivery",
	);
	expect(f.database.core.metaGet(`held-media:${rewrite.opRef}`)).toBeUndefined();
});

test("Korean reply hands off an English note to an English destination without a source-language rewrite", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-handoff-source" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-handoff-source": { engagement: "open" as const, audience: "all" as const },
			"en-handoff-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	const persona = await startPersonaTurn(f, origin, "ko-handoff-human", "한국어로 작업을 넘겨 주세요.");
	f.port.complete(
		persona.opRef,
		"한국어로 정리했습니다.\n\n[HANDOFF:discord/channel/en-handoff-target] This handoff note is written in English. [HANDOFFDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "ko-handoff-source" &&
					message.payload.text.includes("한국어로 정리했습니다."),
			),
		"Korean source reply",
	);
	expect(f.port.sends.some((send) => send.text.includes("Rewrite that reply now in Korean only"))).toBe(false);
	const targetSend = (
		await eventually(
			() => f.port.sends,
			(sends) =>
				sends.some(
					(send) =>
						send.text.includes("[Handoff note from the source session]") &&
						send.text.includes("This handoff note is written in English."),
				),
			"handoff target send",
		)
	).find((send) => send.text.includes("[Handoff note from the source session]"))!;
	f.port.complete(targetSend.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(targetSend.opRef)?.turn_state,
		(state) => state === "done",
		"handoff target turn",
	);
});

test("Korean reply posts an English payload to an English destination without a source-language rewrite", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-post-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-post-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-post-source": { engagement: "open" as const, audience: "all" as const },
			"en-post-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	const persona = await startPersonaTurn(f, origin, "ko-post-human", "한국어로 보고해 주세요.");
	f.port.complete(
		persona.opRef,
		"한국어로 정리했습니다.\n\n[POST:en-post-target] The summary was delivered in English. [POSTDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "en-post-target" &&
					message.payload.text.includes("The summary was delivered in English."),
			),
		"cross-room post",
	);
	expect(f.port.sends.some((send) => send.text.includes("Rewrite that reply now in Korean only"))).toBe(false);
});

test("English reply gets Korean destination context for a cross-locale post", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-post-ko-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-post-ko-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"en-post-ko-source": { engagement: "open" as const, audience: "all" as const },
			"en-post-ko-target": { engagement: "open" as const, audience: "all" as const },
		},
		handoffTargets: { "ko-room": target },
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "en-post-ko-target-human",
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "en-post-ko-human", "Post the summary to the Korean room.");
	expect(persona.text).toContain("Cross-room routing language");
	expect(persona.text).toContain("ko-room -> Korean (ko)");
	expect(persona.text).not.toContain("discord/channel/en-post-ko-target");
	f.port.complete(
		persona.opRef,
		"Posted the summary.\n\n[POST:discord/channel/en-post-ko-target] 요약을 한국어로 전달했습니다. [POSTDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "en-post-ko-target" &&
					message.payload.text.includes("요약을 한국어로"),
			),
		"Korean destination post",
	);
});

test("group prompt omits the private owner DM key from cross-language destinations", async () => {
	const source: OriginRef = { platform: "discord", kind: "channel", conversationId: "group-prompt-source" };
	const ownerDm: OriginRef = {
		platform: "discord",
		kind: "dm",
		conversationId: "private-owner-dm",
		peerId: "private-owner-dm",
	};
	const koreanTarget: OriginRef = { platform: "discord", kind: "channel", conversationId: "group-prompt-ko-target" };
	const f = await fixture({
		ownerTarget: ownerDm,
		channels: {
			"group-prompt-source": { engagement: "open" as const, audience: "all" as const },
			"group-prompt-ko-target": { engagement: "open" as const, audience: "all" as const },
		},
		handoffTargets: { "ko-room": koreanTarget },
	});
	for (const [messageId, target] of [
		["owner-dm-human", ownerDm],
		["ko-target-human", koreanTarget],
	] as const) {
		f.database.transaction((tx) =>
			f.database.inbox.enqueue(tx, {
				messageId,
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "한국어로 부탁해요.",
			}),
		);
	}
	const persona = await startPersonaTurn(f, source, "group-prompt-human", "Please hand this off.");
	expect(persona.text).toContain("Cross-room routing language");
	expect(persona.text).toContain("ko-room -> Korean (ko)");
	expect(persona.text).not.toContain("discord/channel/group-prompt-ko-target");
	expect(persona.text).not.toContain(originKey(ownerDm));
	expect(persona.text).not.toContain("private-owner-dm");
	f.port.complete(persona.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(persona.opRef)?.turn_state,
		(state) => state === "done",
		"group turn settled",
	);
});

test("explicit private DM handoff alias is listed without its canonical key in a group prompt", async () => {
	const source: OriginRef = { platform: "discord", kind: "channel", conversationId: "group-owner-alias-source" };
	const ownerDm: OriginRef = {
		platform: "discord",
		kind: "dm",
		conversationId: "owner-alias-secret",
		peerId: "owner-alias-secret",
	};
	const f = await fixture({
		ownerTarget: ownerDm,
		channels: { "group-owner-alias-source": { engagement: "open" as const, audience: "all" as const } },
		handoffTargets: { "owner-dm": ownerDm },
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "owner-dm-alias-human",
			originKey: originKey(ownerDm),
			originRefJson: JSON.stringify(ownerDm),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, source, "group-owner-alias-human", "Please hand this off.");
	expect(persona.text).toContain("owner-dm -> Korean (ko)");
	expect(persona.text).not.toContain(originKey(ownerDm));
	expect(persona.text).not.toContain("owner-alias-secret");
	f.port.complete(persona.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(persona.opRef)?.turn_state,
		(state) => state === "done",
		"group alias turn settled",
	);
});

test("group prompt omits unaliased configured cross-language destination IDs", async () => {
	const source: OriginRef = { platform: "discord", kind: "channel", conversationId: "group-hidden-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "group-hidden-ko-target" };
	const f = await fixture({
		ownerTarget: source,
		channels: {
			"group-hidden-source": { engagement: "open" as const, audience: "all" as const },
			"group-hidden-ko-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "group-hidden-target-human",
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, source, "group-hidden-human", "Please report the status.");
	expect(persona.text).toContain("Cross-room routing language");
	expect(persona.text).not.toContain("discord/channel/group-hidden-ko-target");
	expect(persona.text).not.toContain("group-hidden-ko-target");
	f.port.complete(persona.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(persona.opRef)?.turn_state,
		(state) => state === "done",
		"group hidden destination turn settled",
	);
});

test("non-owner DM prompt omits configured destination keys and locale classifications", async () => {
	const ownerTarget: OriginRef = { platform: "discord", kind: "channel", conversationId: "dm-owner-room" };
	const nonOwnerDm: OriginRef = {
		platform: "discord",
		kind: "dm",
		conversationId: "non-owner-dm",
		peerId: "stranger-1",
	};
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "dm-hidden-ko-target" };
	const f = await fixture({
		ownerTarget,
		channels: { "dm-hidden-ko-target": { engagement: "open" as const, audience: "all" as const } },
		handoffTargets: { "ko-room": target },
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "dm-hidden-target-human",
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, nonOwnerDm, "non-owner-dm-human", "Please report the status.");
	expect(persona.text).toContain("Cross-room routing language");
	expect(persona.text).not.toContain("dm-hidden-ko-target");
	expect(persona.text).not.toContain("ko-room");
	expect(persona.text).not.toContain("Korean (ko)");
	f.port.complete(persona.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(persona.opRef)?.turn_state,
		(state) => state === "done",
		"non-owner DM turn settled",
	);
});

test("DM prompt keeps configured cross-language destination keys", async () => {
	const source: OriginRef = {
		platform: "discord",
		kind: "dm",
		conversationId: "dm-language-source",
		peerId: "dm-language-source",
	};
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "dm-ko-target" };
	const f = await fixture({
		ownerTarget: source,
		channels: { "dm-ko-target": { engagement: "open" as const, audience: "all" as const } },
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "dm-target-human",
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, source, "dm-language-human", "Please report the status.");
	expect(persona.text).toContain("discord/channel/dm-ko-target -> Korean (ko)");
	f.port.complete(persona.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(persona.opRef)?.turn_state,
		(state) => state === "done",
		"DM destination turn settled",
	);
});

test("English reply gets Korean destination context for a cross-locale handoff", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-handoff-ko-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-handoff-ko-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"en-handoff-ko-source": { engagement: "open" as const, audience: "all" as const },
			"en-handoff-ko-target": { engagement: "open" as const, audience: "all" as const },
		},
		handoffTargets: { "ko-room": target },
	});
	const targetSeed = await startPersonaTurn(f, target, "en-handoff-ko-target-human", "한국어로 부탁해요.");
	f.port.complete(targetSeed.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(targetSeed.opRef)?.turn_state,
		(state) => state === "done",
		"target language seed turn",
	);
	const persona = await startPersonaTurn(f, origin, "en-handoff-ko-human", "Hand this off to the Korean room.");
	expect(persona.text).toContain("Cross-room routing language");
	expect(persona.text).toContain("ko-room -> Korean (ko)");
	expect(persona.text).not.toContain("discord/channel/en-handoff-ko-target");
	f.port.complete(persona.opRef, "Handing this off.\n\n[HANDOFF:ko-room] 한국어로 넘길 작업입니다. [HANDOFFDONE]");
	const targetSend = (
		await eventually(
			() => f.port.sends,
			(sends) =>
				sends.some(
					(send) =>
						send.text.includes("[Handoff note from the source session]") &&
						send.text.includes("한국어로 넘길 작업입니다."),
				),
			"Korean handoff target send",
		)
	).find((send) => send.text.includes("[Handoff note from the source session]"))!;
	f.port.complete(targetSend.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(targetSend.opRef)?.turn_state,
		(state) => state === "done",
		"handoff target turn",
	);
});

test("cross-locale handoff validation still withholds a note in the wrong destination language", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-handoff-bad-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-handoff-bad-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"en-handoff-bad-source": { engagement: "open" as const, audience: "all" as const },
			"en-handoff-bad-target": { engagement: "open" as const, audience: "all" as const },
		},
		handoffTargets: { "ko-bad-room": target },
	});
	const targetSeed = await startPersonaTurn(f, target, "en-handoff-bad-target-human", "한국어로 부탁해요.");
	f.port.complete(targetSeed.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(targetSeed.opRef)?.turn_state,
		(state) => state === "done",
		"target language seed turn",
	);
	const persona = await startPersonaTurn(f, origin, "en-handoff-bad-human", "Hand this off to the Korean room.");
	f.port.complete(
		persona.opRef,
		"Handing this off.\n\n[HANDOFF:ko-bad-room] This English note does not match the destination. [HANDOFFDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "en-handoff-bad-source" &&
					message.payload.text.includes("did not match the destination conversation language"),
			),
		"blocked handoff source notice",
	);
	expect(f.port.sends.some((send) => send.text.includes("[Handoff note from the source session]"))).toBe(false);
});

test("a handoff language failure notice is localized for a Korean source", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-handoff-bad-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-handoff-bad-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-handoff-bad-source": { engagement: "open" as const, audience: "all" as const },
			"ko-handoff-bad-target": { engagement: "open" as const, audience: "all" as const },
		},
		handoffTargets: { "ko-bad-room": target },
	});
	const targetSeed = await startPersonaTurn(f, target, "ko-handoff-bad-target-human", "한국어로 부탁해요.");
	f.port.complete(targetSeed.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(targetSeed.opRef)?.turn_state,
		(state) => state === "done",
		"target language seed turn",
	);
	const persona = await startPersonaTurn(f, origin, "ko-handoff-bad-human", "한국어로 작업을 넘겨 주세요.");
	f.port.complete(
		persona.opRef,
		"넘기겠습니다.\n\n[HANDOFF:ko-bad-room] This English note does not match the destination. [HANDOFFDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "ko-handoff-bad-source" &&
					message.payload.text.includes("핸드오프 실패"),
			),
		"localized blocked handoff notice",
	);
	const notice = chatMessages(f).find(
		(message) =>
			message.payload.origin.conversationId === "ko-handoff-bad-source" &&
			message.payload.text.includes("핸드오프 실패"),
	)!;
	expect(notice.payload.text).toContain("핸드오프 메모가 대상 대화의 언어와 일치하지 않습니다");
	expect(notice.payload.text).not.toContain("did not match the destination conversation language");
	expect(f.port.sends.some((send) => send.text.includes("[Handoff note from the source session]"))).toBe(false);
});

test("a Slack thread handoff locale falls back to the parent-stored human root context", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-handoff-thread-source" };
	const target: OriginRef = {
		platform: "slack",
		kind: "thread",
		conversationId: "C1:1700000000.000300",
		parentId: "C1",
	};
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"en-handoff-thread-source": { engagement: "open" as const, audience: "all" as const },
			"slack:C1": { engagement: "open" as const, audience: "all" as const },
		},
		handoffTargets: { "ko-slack-thread": target },
	});
	const parentKey = originKey({ platform: "slack", kind: "channel", conversationId: "C1" });
	f.database.transaction((tx) =>
		f.database.inbox.contextRecord(tx, {
			messageId: target.conversationId,
			originKey: parentKey,
			authorId: "human-1",
			authorName: "Alice",
			authorIsBot: false,
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "en-handoff-thread-human", "Hand this off to the Korean thread.");
	expect(persona.text).toContain("ko-slack-thread");
	expect(persona.text).toContain("Korean (ko)");
	f.port.complete(
		persona.opRef,
		"Handing this off.\n\n[HANDOFF:ko-slack-thread] This English note does not match the destination. [HANDOFFDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "en-handoff-thread-source" &&
					message.payload.text.includes("did not match the destination conversation language"),
			),
		"blocked handoff for parent-stored root locale",
	);
	expect(f.port.sends.some((send) => send.text.includes("[Handoff note from the source session]"))).toBe(false);
});

test("a legacy context-only Slack thread root with unknown provenance falls back to the default locale", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-legacy-thread-source" };
	const target: OriginRef = {
		platform: "slack",
		kind: "thread",
		conversationId: "C-legacy:1700000000.000300",
		parentId: "C-legacy",
	};
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"en-legacy-thread-source": { engagement: "open" as const, audience: "all" as const },
			"slack:C-legacy": { engagement: "open" as const, audience: "all" as const },
		},
		handoffTargets: { "ko-legacy-thread": target },
	});
	const parentKey = originKey({ platform: "slack", kind: "channel", conversationId: "C-legacy" });
	f.database.transaction((tx) =>
		f.database.inbox.contextRecord(tx, {
			messageId: target.conversationId,
			originKey: parentKey,
			authorId: "human-1",
			authorName: "Alice",
			body: "한국어로 부탁해요.",
		}),
	);
	expect(f.database.inbox.contextRowByMessage(parentKey, target.conversationId)?.author_is_bot).toBeNull();
	expect(f.database.inbox.latestHumanBody(originKey(target))).toBeUndefined();
	const persona = await startPersonaTurn(f, origin, "en-legacy-thread-human", "Hand this off to the Korean thread.");
	expect(persona.text).not.toContain("Korean (ko)");
	f.port.complete(
		persona.opRef,
		"Handing this off.\n\n[HANDOFF:ko-legacy-thread] 한국어로 넘길 작업입니다. [HANDOFFDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "en-legacy-thread-source" &&
					message.payload.text.includes("did not match the destination conversation language"),
			),
		"blocked handoff for legacy unknown-provenance root locale",
	);
	expect(f.port.sends.some((send) => send.text.includes("[Handoff note from the source session]"))).toBe(false);
});

test("a newer unengaged human context message sets the destination locale and guard", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-context-order-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-context-order-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"en-context-order-source": { engagement: "open" as const, audience: "all" as const },
			"ko-context-order-target": { engagement: "open" as const, audience: "all" as const },
		},
		handoffTargets: { "ko-context-room": target },
	});
	const targetKey = originKey(target);
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "old-engaged-english",
			originKey: targetKey,
			originRefJson: JSON.stringify(target),
			body: "Please summarize the deployment status.",
			engagementJson: JSON.stringify({ mentioned: true, group: true, authorId: "human-1" }),
			receivedAt: "2026-01-01T00:00:00.000Z",
		}),
	);
	const declined = await f.client.request("chat.send", {
		origin: target,
		messageId: "new-declined-korean",
		text: "한국어로 부탁해요.",
		receivedAt: "2026-01-01T00:01:00.000Z",
		engagement: { mentioned: true, group: true, authorId: "human-1", authorName: "Alice", contextOnly: true },
	});
	expect(declined.error).toBeUndefined();
	expect(declined.result).toEqual({ turnId: null, engaged: false });
	expect(f.database.inbox.contextRowByMessage(targetKey, "new-declined-korean")?.author_is_bot).toBe(0);
	const persona = await startPersonaTurn(f, origin, "en-context-order-human", "Hand this off to the target room.");
	expect(persona.text).toContain("ko-context-room -> Korean (ko)");
	f.port.complete(
		persona.opRef,
		"Handing this off.\n\n[HANDOFF:ko-context-room] This English note does not match the destination. [HANDOFFDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "en-context-order-source" &&
					message.payload.text.includes("did not match the destination conversation language"),
			),
		"blocked handoff for newer unengaged context locale",
	);
	expect(f.port.sends.some((send) => send.text.includes("[Handoff note from the source session]"))).toBe(false);
});

test("a language-blocked interim post notifies the source when the final reply is silent", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-interim-post-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-interim-post-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-interim-post-source": { engagement: "open" as const, audience: "all" as const },
			"ko-interim-post-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "ko-interim-post-target-human",
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "ko-interim-post-human", "한국어로 보고해 주세요.");
	f.port.emitAssistant(
		persona.sessionId,
		"[POST:discord/channel/ko-interim-post-target] 修正内容と判定結果の独立確認も始めました。 [POSTDONE]",
		"interim-blocked-post",
		persona.opRef,
	);
	await Bun.sleep(20);
	f.port.complete(persona.opRef, "[SILENT]");
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "ko-interim-post-source" &&
					message.payload.text.includes("[언어 가드]"),
			),
		"localized source notice for blocked interim post",
	);
	await eventually(
		() => f.database.inbox.turnRow(persona.opRef)?.turn_state,
		(state) => state === "done",
		"turn settled",
	);
	expect(
		chatMessages(f).filter(
			(message) =>
				message.payload.origin.conversationId === "ko-interim-post-source" &&
				message.payload.text.includes("[언어 가드]"),
		),
	).toHaveLength(1);
	expect(
		chatMessages(f).some(
			(message) =>
				message.payload.origin.conversationId === "ko-interim-post-target" && message.payload.text.includes("修正内容"),
		),
	).toBe(false);
});

test("Korean reply with a Japanese post to a Korean destination is withheld by destination policy", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-post-ko-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-post-ko-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-post-ko-source": { engagement: "open" as const, audience: "all" as const },
			"ko-post-ko-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "ko-target-human",
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "ko-post-ko-human", "한국어로 보고해 주세요.");
	f.port.complete(
		persona.opRef,
		"한국어로 정리했습니다.\n\n[POST:ko-post-ko-target] 修正内容と判定結果の独立確認も始めました。 [POSTDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "ko-post-ko-source" &&
					message.payload.text.includes("한국어로 정리했습니다."),
			),
		"Korean source reply",
	);
	await Bun.sleep(50);
	expect(
		chatMessages(f).some(
			(message) =>
				message.payload.origin.conversationId === "ko-post-ko-target" && message.payload.text.includes("修正内容"),
		),
	).toBe(false);
});

test("a language-blocked routed post notice names the destination language in the source locale", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-post-notice-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-post-notice-ko-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"en-post-notice-source": { engagement: "open" as const, audience: "all" as const },
			"en-post-notice-ko-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "en-post-notice-target-human",
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "en-post-notice-human", "Post the summary to the Korean room.");
	f.port.complete(
		persona.opRef,
		"[POST:discord/channel/en-post-notice-ko-target] 修正内容と判定結果の独立確認も始めました。 [POSTDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "en-post-notice-source" &&
					message.payload.text === EN_CATALOG["post.withheld.language"],
			),
		"English source notice naming destination language",
	);
	const notices = chatMessages(f)
		.filter((message) => message.payload.origin.conversationId === "en-post-notice-source")
		.map((message) => message.payload.text);
	expect(notices).toContain(EN_CATALOG["post.withheld.language"]);
	expect(notices.join("\n")).toContain("destination conversation's language");
	expect(notices.join("\n")).not.toContain("Korean");
	expect(notices.join("\n")).not.toContain("the conversation language");
	expect(
		chatMessages(f).some(
			(message) =>
				message.payload.origin.conversationId === "en-post-notice-ko-target" &&
				message.payload.text.includes("修正内容"),
		),
	).toBe(false);
});

test("a language-blocked terminal post is withheld with a localized source notice", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-post-only-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-post-only-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-post-only-source": { engagement: "open" as const, audience: "all" as const },
			"ko-post-only-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "ko-post-only-target-human",
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "ko-post-only-human", "한국어로 보고해 주세요.");
	f.port.complete(persona.opRef, "[POST:ko-post-only-target] 修正内容と判定結果の独立確認も始めました。 [POSTDONE]");
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "ko-post-only-source" &&
					message.payload.text.includes("[언어 가드]"),
			),
		"source-side language withheld notice",
	);
	await Bun.sleep(50);
	expect(
		chatMessages(f).some(
			(message) =>
				message.payload.origin.conversationId === "ko-post-only-target" && message.payload.text.includes("修正内容"),
		),
	).toBe(false);
	expect(f.database.outbox.rows().some((row) => row.origin_key === originKey(target))).toBe(false);
});

test("a mixed terminal reply keeps its Korean local part and reports the blocked post", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-post-mixed-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-post-mixed-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-post-mixed-source": { engagement: "open" as const, audience: "all" as const },
			"ko-post-mixed-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "ko-post-mixed-target-human",
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "ko-post-mixed-human", "한국어로 보고해 주세요.");
	f.port.complete(
		persona.opRef,
		"한국어로 정리했습니다.\n\n[POST:ko-post-mixed-target] 修正内容と判定結果の独立確認も始めました。 [POSTDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "ko-post-mixed-source" &&
					message.payload.text.includes("[언어 가드]"),
			),
		"mixed source-side language withheld notice",
	);
	expect(
		chatMessages(f)
			.filter((message) => message.payload.origin.conversationId === "ko-post-mixed-source")
			.map((message) => message.payload.text),
	).toEqual(["한국어로 정리했습니다.", expect.stringContaining("[언어 가드]")]);
	await Bun.sleep(50);
	expect(
		chatMessages(f).some(
			(message) =>
				message.payload.origin.conversationId === "ko-post-mixed-target" && message.payload.text.includes("修正内容"),
		),
	).toBe(false);
});

test("withholding a local reply keeps its valid handoff", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-withhold-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-withhold-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-withhold-source": { engagement: "open" as const, audience: "all" as const },
			"ko-withhold-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	const targetSeed = await startPersonaTurn(f, target, "ko-withhold-target-human", "한국어로 부탁해요.");
	f.port.complete(targetSeed.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(targetSeed.opRef)?.turn_state,
		(state) => state === "done",
		"target language seed turn",
	);
	const persona = await startPersonaTurn(f, origin, "ko-withhold-human", "한국어로 작업해 주세요.");
	// An open tool protects the turn from requeueing: the guard must withhold the
	// local reply while still preserving its valid routed handoff.
	f.port.emitTool(persona.sessionId, { toolName: "bash" });
	await Bun.sleep(10);
	f.port.complete(
		persona.opRef,
		"修正内容と判定結果の独立確認も始めました。\n\n[HANDOFF:discord/channel/ko-withhold-target] 한국어로 넘길 작업입니다. [HANDOFFDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "ko-withhold-source" &&
					message.payload.text.includes("[언어 가드]"),
			),
		"withheld Korean notice",
	);
	const targetSend = (
		await eventually(
			() => f.port.sends,
			(sends) =>
				sends.some(
					(send) =>
						send.text.includes("[Handoff note from the source session]") &&
						send.text.includes("한국어로 넘길 작업입니다."),
				),
			"preserved handoff target send",
		)
	).find((send) => send.text.includes("[Handoff note from the source session]"))!;
	f.port.complete(targetSend.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(targetSend.opRef)?.turn_state,
		(state) => state === "done",
		"preserved handoff target turn",
	);
	expect(f.port.sends.some((send) => send.text.includes("Rewrite that reply now in Korean only"))).toBe(false);
});

test("a language-guard rewrite carries terminal-only HANDOFF payloads to the retried turn", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-handoff-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-handoff-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-rewrite-handoff-source": { engagement: "open" as const, audience: "all" as const },
			"ko-rewrite-handoff-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	const targetSeed = await startPersonaTurn(f, target, "ko-rewrite-handoff-target-human", "한국어로 부탁해요.");
	f.port.complete(targetSeed.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(targetSeed.opRef)?.turn_state,
		(state) => state === "done",
		"target language seed turn",
	);
	const persona = await startPersonaTurn(f, origin, "ko-rewrite-handoff-human", "한국어로 작업을 넘겨 주세요.");
	f.port.complete(
		persona.opRef,
		"修正内容と判定結果の独立確認も始めました。\n\n[HANDOFF:discord/channel/ko-rewrite-handoff-target] 한국어로 넘길 작업입니다. [HANDOFFDONE]",
	);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request for terminal language violation",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	f.port.complete(rewrite.opRef, "수정 내용을 확인했습니다.");
	const targetSend = (
		await eventually(
			() => f.port.sends,
			(sends) =>
				sends.some(
					(send) =>
						send.text.includes("[Handoff note from the source session]") &&
						send.text.includes("한국어로 넘길 작업입니다."),
				),
			"carried terminal handoff send",
		)
	).find((send) => send.text.includes("[Handoff note from the source session]"))!;
	f.port.complete(targetSend.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(targetSend.opRef)?.turn_state,
		(state) => state === "done",
		"carried handoff target turn",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "ko-rewrite-handoff-source" &&
					message.payload.text === "수정 내용을 확인했습니다.",
			),
		"rewritten Korean source reply",
	);
});

test("a carried terminal HANDOFF survives a crash before target enqueue and recovers after restart", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-crash-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-crash-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-rewrite-crash-source": { engagement: "open" as const, audience: "all" as const },
			"ko-rewrite-crash-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	const sourceKey = originKey(origin);
	const targetKey = originKey(target);
	const targetSeed = await startPersonaTurn(f, target, "ko-rewrite-crash-target-human", "한국어로 부탁해요.");
	f.port.complete(targetSeed.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(targetSeed.opRef)?.turn_state,
		(state) => state === "done",
		"target language seed turn",
	);
	const persona = await startPersonaTurn(f, origin, "ko-rewrite-crash-human", "한국어로 작업을 넘겨 주세요.");
	f.port.complete(
		persona.opRef,
		"修正内容と判定結果の独立確認も始めました。\n\n[HANDOFF:discord/channel/ko-rewrite-crash-target] 한국어로 넘길 작업입니다. [HANDOFFDONE]",
	);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request for terminal language violation",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	const heldKey = `held-handoffs:${rewrite.opRef}`;
	const handoffId = handoffMessageId(sourceKey, "ko-rewrite-crash-human", targetKey);
	expect(f.database.core.metaGet(heldKey)).toContain("한국어로 넘길 작업입니다.");

	const originalEnqueue = f.database.inbox.enqueue.bind(f.database.inbox);
	let failed = false;
	(f.database.inbox as { enqueue: typeof originalEnqueue }).enqueue = (tx, row) => {
		if (!failed && row.messageId.startsWith("handoff:")) {
			failed = true;
			throw new Error("simulated crash before target enqueue");
		}
		return originalEnqueue(tx, row);
	};
	f.port.complete(rewrite.opRef, "수정 내용을 확인했습니다.");
	await eventually(
		() => failed,
		(value) => value,
		"simulated handoff enqueue crash",
	);
	await Bun.sleep(50);
	expect(f.database.core.metaGet(heldKey)).toContain("한국어로 넘길 작업입니다.");
	expect(f.database.inbox.messageRow(handoffId, targetKey)).toBeUndefined();

	f.client.close();
	await f.server.stop();
	const reopened = await Store.open(join(f.home, "gateway.db"));
	const sourceSession = reopened.bindings.getSessionRecord(sourceKey);
	if (!sourceSession) throw new Error("source session binding missing after restart");
	const restartedPort = new ScriptedSessionPort({
		onBind: (input) => {
			const known = reopened.bindings.getSessionRecord(input.originKey);
			return known?.epoch === input.epoch && known.sessionId ? known.sessionId : crypto.randomUUID();
		},
	});
	for (const key of [sourceKey, targetKey]) {
		const known = reopened.bindings.getSessionRecord(key);
		if (known) restartedPort.setSessionState(known.sessionId, { live: true, repo: join(f.home, "workspace") });
	}
	restartedPort.seedOperation(rewrite.opRef, sourceSession.sessionId, "terminal_ok", "수정 내용을 확인했습니다.");
	attachTestBrokerOwnership(reopened, restartedPort, join(f.home, "agent"));
	const restartedServer = await startUnixServer({
		config: f.config,
		database: reopened,
		sessionPort: restartedPort,
		onStop: () => reopened.close(),
	});
	const restartedClient = await connect(f.config.socketPath);
	await Bun.sleep(10);
	const oldIndex = fixtures.indexOf(f);
	if (oldIndex >= 0) fixtures.splice(oldIndex, 1);
	fixtures.push({
		home: f.home,
		server: restartedServer,
		database: reopened,
		port: restartedPort,
		client: restartedClient,
		config: f.config,
	});

	const targetSend = (
		await eventually(
			() => restartedPort.sends,
			(sends) =>
				sends.some(
					(send) =>
						send.text.includes("[Handoff note from the source session]") &&
						send.text.includes("한국어로 넘길 작업입니다."),
				),
			"recovered carried handoff send",
		)
	).find((send) => send.text.includes("[Handoff note from the source session]"))!;
	expect(reopened.inbox.messageRow(handoffId, targetKey)).toBeDefined();
	expect(reopened.core.metaGet(heldKey)).toBeUndefined();
	restartedPort.complete(targetSend.opRef, "[SILENT]");
	await eventually(
		() => reopened.inbox.turnRow(targetSend.opRef)?.turn_state,
		(state) => state === "done",
		"recovered handoff target turn",
	);
});

test("a language-blocked post notifies the source when Korean prose targets an English destination", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-guard-post-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-guard-post-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"en-guard-post-source": { engagement: "open" as const, audience: "all" as const },
			"en-guard-post-target": { engagement: "open" as const, audience: "all" as const },
		},
	});
	const persona = await startPersonaTurn(f, origin, "en-guard-post-human", "Post the summary to the target room.");
	f.port.complete(
		persona.opRef,
		"Summary posted.\n\n[POST:discord/channel/en-guard-post-target] 요약을 한국어로 전달했습니다. [POSTDONE]",
	);
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "en-guard-post-source" &&
					message.payload.text === EN_CATALOG["post.withheld.language"],
			),
		"English destination withheld post notice",
	);
	expect(
		chatMessages(f).some(
			(message) =>
				message.payload.origin.conversationId === "en-guard-post-target" && message.payload.text.includes("요약을"),
		),
	).toBe(false);
	expect(f.database.outbox.rows().some((row) => row.origin_key === originKey(target))).toBe(false);
});

test("a language-blocked handoff rejects Korean prose bound for an English destination", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-guard-handoff-source" };
	const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "en-guard-handoff-target" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"en-guard-handoff-source": { engagement: "open" as const, audience: "all" as const },
			"en-guard-handoff-target": { engagement: "open" as const, audience: "all" as const },
		},
		handoffTargets: { "en-room": target },
	});
	const persona = await startPersonaTurn(f, origin, "en-guard-handoff-human", "Hand this off to the English room.");
	f.port.complete(persona.opRef, "Handing this off.\n\n[HANDOFF:en-room] 요약을 한국어로 전달했습니다. [HANDOFFDONE]");
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "en-guard-handoff-source" &&
					message.payload.text.includes("did not match the destination conversation language"),
			),
		"English destination rejected handoff notice",
	);
	expect(f.port.sends.some((send) => send.text.includes("[Handoff note from the source session]"))).toBe(false);
});

test("a language-blocked handoff on a lane-report turn renders in the source conversation locale", async () => {
	const origin: OriginRef = {
		platform: "discord",
		kind: "channel",
		conversationId: "ko-lane-report-handoff-source",
	};
	const target: OriginRef = {
		platform: "discord",
		kind: "channel",
		conversationId: "en-lane-report-handoff-target",
	};
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"ko-lane-report-handoff-source": { engagement: "open" as const, audience: "all" as const },
			"en-lane-report-handoff-target": { engagement: "open" as const, audience: "all" as const },
		},
		handoffTargets: { "en-room": target },
	});
	const persona = await startPersonaTurn(f, origin, "ko-lane-report-handoff-human", "한국어로 작업을 부탁해요.");
	await silencePersona(f, persona.opRef);
	const lane = await startLane(f, "report-locale-worker", persona.sessionId);
	await settleLane(f, lane.result.opRef, "English monitor report body.");
	const reportSend = (
		await eventually(
			() => f.port.sends,
			(sends) =>
				sends.some(
					(send) =>
						send.text.includes("[Internal report from another Gajae session") &&
						send.text.includes("English monitor report body."),
				),
			"lane-report wake send",
		)
	).find((send) => send.text.includes("English monitor report body."));
	if (!reportSend) throw new Error("lane-report wake send missing");
	f.port.complete(reportSend.opRef, "넘기겠습니다.\n\n[HANDOFF:en-room] 요약을 한국어로 전달했습니다. [HANDOFFDONE]");
	await eventually(
		() => chatMessages(f),
		(messages) =>
			messages.some(
				(message) =>
					message.payload.origin.conversationId === "ko-lane-report-handoff-source" &&
					message.payload.text.includes("핸드오프 메모가 대상 대화의 언어와 일치하지 않습니다") &&
					message.payload.text.includes("핸드오프 실패"),
			),
		"Korean source-locale withheld handoff notice",
	);
	expect(f.port.sends.some((send) => send.text.includes("[Handoff note from the source session]"))).toBe(false);
});

test("active lane-report steer carries the latest human language, not the turn-start snapshot", async () => {
	const origin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-stale-language",
		parentId: "channel-stale-language",
	};
	const f = await fixture({
		ownerTarget: origin,
		channels: { "channel-stale-language": { engagement: "open" as const, audience: "all" as const } },
	});
	const persona = await startPersonaTurn(f, origin, "en-trigger", "Please start the work.");
	const response = await f.client.request("chat.send", {
		origin,
		messageId: "ko-human-steer",
		text: "한국어로 답해 주세요.",
		engagement: { mentioned: true, group: true, authorId: "human-1", authorName: "Alice" },
	});
	expect(response.error).toBeUndefined();
	await eventually(
		() => f.port.steers.length,
		(length) => length === 1,
		"Korean human steer",
	);
	const lane = await startLane(f, "stale-language-worker", persona.sessionId);
	await settleLane(f, lane.result.opRef, "worker done");
	const steers = await eventually(
		() => f.port.steers,
		(items) => items.some((steer) => steer.text.includes("[Internal report that arrived while you were working")),
		"lane-report steer",
	);
	const reportSteer = steers.find((steer) =>
		steer.text.includes("[Internal report that arrived while you were working"),
	)!;
	expect(reportSteer.text).toContain("Conversation language: Korean (ko)");
	f.port.complete(persona.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(persona.opRef)?.turn_state,
		(state) => state === "done",
		"persona turn settled",
	);
});

test("AC-C idle persona is woken with one send carrying the internal lane report", async () => {
	const f = await fixture();
	const personaSessionId = crypto.randomUUID();
	await bindPersonaSession(f, rootKey, personaSessionId);
	const lane = await startLane(f, "idle-worker", personaSessionId);
	await settleLane(f, lane.result.opRef, "idle report");
	const reportId = f.database.work.workAttemptGet(lane.result.opRef)!.reportId;
	const sends = await eventually(
		() => f.port.sends,
		(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
		"persona wake send",
	);
	const reportSend = sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
	expect(reportSend.text).toContain("[lane idle-worker] completed: idle report");
	expect(reportSend.sessionId).toBe(personaSessionId);
	expect(f.database.inbox.turnRows(reportSend.opRef)).toMatchObject([
		expect.objectContaining({ message_id: reportId, source: "lane_report", origin_key: rootKey }),
	]);
	expect(chatMessages(f)).toHaveLength(0);
	f.port.complete(reportSend.opRef, "ack");
	await eventually(
		() => chatMessages(f),
		(messages) => messages.length === 1,
		"woken persona reply",
	);
	expect(chatMessages(f)[0]?.payload.text).toBe("ack");
});

test("a lane-report turn can [POST:] its result line to another configured channel", async () => {
	const f = await fixture({
		channels: {
			"parent-channel": { engagement: "open", audience: "all" },
			"report-room": { engagement: "open", audience: "all" },
		},
	});
	const personaSessionId = crypto.randomUUID();
	await bindPersonaSession(f, rootKey, personaSessionId);
	const lane = await startLane(f, "post-worker", personaSessionId);
	await settleLane(f, lane.result.opRef, "deployed");
	const sends = await eventually(
		() => f.port.sends,
		(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
		"persona wake send",
	);
	const reportSend = sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
	f.port.complete(
		reportSend.opRef,
		"deploy finished\n[BREAK]\n[POST:discord/channel/report-room] done: deploy <#parent-channel>",
	);
	await eventually(
		() => chatMessages(f),
		(messages) => messages.length === 2,
		"lane-report reply and post",
	);
	expect(chatMessages(f).map((frame) => [frame.payload.origin.conversationId, frame.payload.text])).toEqual([
		["parent-channel", "deploy finished"],
		["report-room", "done: deploy <#parent-channel>"],
	]);
	expect(f.database.outbox.rows().filter((row) => row.origin_key === "discord/channel/report-room")).toHaveLength(1);
});

for (const [label, callerSessionId] of [
	["no caller id", undefined],
	["unknown caller id", "unknown-session-id"],
] as const) {
	test(`AC-D ${label} routes to the ownerTarget persona`, async () => {
		const f = await fixture();
		const personaSessionId = crypto.randomUUID();
		await bindPersonaSession(f, rootKey, personaSessionId);
		const lane = await startLane(f, `owner-${label.replaceAll(" ", "-")}`, callerSessionId);
		await settleLane(f, lane.result.opRef, "owner report");
		const runtime = f.database.work.workAttemptGet(lane.result.opRef)!;
		expect(runtime.parent).toMatchObject({ kind: "persona", originKey: rootKey });
		const report = await eventually(
			() => f.port.sends,
			(sends) => Boolean(sends.find((send) => send.text.includes("[Internal report from another Gajae session"))),
			"owner-target report turn",
		);
		const reportSend = report.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
		expect(reportSend.sessionId).toBe(personaSessionId);
		expect(chatMessages(f)).toHaveLength(0);
		await silencePersona(f, reportSend.opRef);
	});
}

test("AC-D no ownerTarget settles durably as no_target without inbound row or post", async () => {
	const f = await fixture({ ownerTarget: false });
	const lane = await startLane(f, "status-only");
	await settleLane(f, lane.result.opRef, "no destination");
	const runtime = f.database.work.workAttemptGet(lane.result.opRef)!;
	expect(runtime).toMatchObject({ parent: null, decision: "no_target" });
	expect(f.database.work.laneReportsByParent("status-only")).toEqual([]);
	expect(f.database.outbox.rows()).toEqual([]);
	expect(f.database.inbox.turnRows(lane.result.opRef)).toEqual([]);
	expect(chatMessages(f)).toHaveLength(0);
});

const monitorTargetOrigin: OriginRef = {
	platform: "telegram",
	kind: "topic",
	conversationId: "-1004317403746.2",
	parentId: "-1004317403746",
};

function createMonitor(
	f: Awaited<ReturnType<typeof fixture>>,
	channelTarget: { readonly origin: unknown } | null,
	publication?: MonitorPublication,
): { readonly monitorId: string; readonly sessionKey: string } {
	const monitorId = crypto.randomUUID();
	f.database.transaction((tx) =>
		f.database.monitors.create(tx, {
			id: monitorId,
			name: `monitor-${monitorId.slice(0, 8)}`,
			triggerJson: JSON.stringify({ kind: "cron", schedule: "0 0 1 1 *" }),
			eventTypesJson: JSON.stringify(["github.activity"]),
			burstPolicy: "coalesce",
			channelTargetJson: channelTarget ? JSON.stringify(channelTarget) : null,
			publicationJson: publication ? JSON.stringify(publication) : null,
			enabled: false,
			instruction: null,
			modelJson: null,
			serviceTier: null,
		}),
	);
	return { monitorId, sessionKey: originKey(monitorSessionOrigin(monitorId, "github.activity")) };
}

async function captureParentLog<T>(run: () => Promise<T>): Promise<{ readonly value: T; readonly lines: string[] }> {
	const lines: string[] = [];
	const original = console.info;
	console.info = (...args: unknown[]) => {
		const line = args.map(String).join(" ");
		if (line.startsWith("work_parent_")) lines.push(line);
		original(...args);
	};
	try {
		return { value: await run(), lines };
	} finally {
		console.info = original;
	}
}

test("a lane started from a monitor turn reports to the monitor's channel target conversation", async () => {
	const f = await fixture();
	const targetKey = originKey(monitorTargetOrigin);
	const ownerSessionId = await bindPersonaSession(f, rootKey);
	const targetSessionId = await bindPersonaSession(f, targetKey);
	const monitor = createMonitor(f, { origin: monitorTargetOrigin });
	const monitorSessionId = await bindPersonaSession(f, monitor.sessionKey);
	const { value: lane, lines } = await captureParentLog(() => startLane(f, "monitor-fix", monitorSessionId));
	expect(lane.error).toBeUndefined();
	expect(lines).toEqual([
		`work_parent_resolved verb=start name=monitor-fix source=monitor kind=persona monitor=${monitor.monitorId}`,
	]);
	await settleLane(f, lane.result.opRef, "monitor fix done");
	const runtime = f.database.work.workAttemptGet(lane.result.opRef)!;
	expect(runtime.parent).toEqual({ kind: "persona", originKey: targetKey, origin: monitorTargetOrigin });
	const sends = await eventually(
		() => f.port.sends,
		(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
		"monitor target report turn",
	);
	const reportSend = sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
	expect(reportSend.text).toContain("[lane monitor-fix] completed: monitor fix done");
	expect(reportSend.sessionId).toBe(targetSessionId);
	expect(reportSend.sessionId).not.toBe(ownerSessionId);
	expect(f.database.inbox.turnRows(reportSend.opRef)).toMatchObject([
		expect.objectContaining({ message_id: runtime.reportId, source: "lane_report", origin_key: targetKey }),
	]);
	await silencePersona(f, reportSend.opRef);
});

for (const [label, channelTarget, reason] of [
	["without a channel target", null, "no_channel_target"],
	[
		"with a non-chat channel target",
		{ origin: { platform: "monitor", kind: "eventtype", conversationId: "x" } },
		"channel_target_not_chat",
	],
	["with a malformed channel target", { origin: { platform: "telegram" } }, "channel_target_invalid"],
] as const) {
	test(`a lane started from a monitor turn ${label} falls back to the owner with a recorded reason`, async () => {
		const f = await fixture();
		await bindPersonaSession(f, rootKey);
		const monitor = createMonitor(f, channelTarget);
		const monitorSessionId = await bindPersonaSession(f, monitor.sessionKey);
		const { value: lane, lines } = await captureParentLog(() => startLane(f, "monitor-owner", monitorSessionId));
		expect(lane.error).toBeUndefined();
		expect(lines).toEqual([
			`work_parent_resolved verb=start name=monitor-owner source=owner kind=persona fallback=monitor_${reason} monitor=${monitor.monitorId}`,
		]);
		await settleLane(f, lane.result.opRef, "owner fallback");
		expect(f.database.work.workAttemptGet(lane.result.opRef)!.parent).toMatchObject({
			kind: "persona",
			originKey: rootKey,
		});
		const sends = await eventually(
			() => f.port.sends,
			(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
			"owner fallback report turn",
		);
		await silencePersona(
			f,
			sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!.opRef,
		);
	});
}

test("a lane started from a deleted monitor's session falls back to the owner with a recorded reason", async () => {
	const f = await fixture();
	await bindPersonaSession(f, rootKey);
	const monitor = createMonitor(f, { origin: monitorTargetOrigin });
	const monitorSessionId = await bindPersonaSession(f, monitor.sessionKey);
	f.database.transaction((tx) => f.database.monitors.delete(tx, monitor.monitorId));
	const { lines } = await captureParentLog(() => startLane(f, "monitor-gone", monitorSessionId));
	expect(lines).toEqual([
		`work_parent_resolved verb=start name=monitor-gone source=owner kind=persona fallback=monitor_not_found monitor=${monitor.monitorId}`,
	]);
});

test("a lane started from a legacy unscoped monitor session falls back to the owner with a recorded reason", async () => {
	const f = await fixture();
	await bindPersonaSession(f, rootKey);
	const legacySessionId = await bindPersonaSession(f, originKey(eventTypeOrigin("memory.audit")));
	const { lines } = await captureParentLog(() => startLane(f, "monitor-legacy", legacySessionId));
	expect(lines).toEqual([
		"work_parent_resolved verb=start name=monitor-legacy source=owner kind=persona fallback=monitor_id_missing",
	]);
});

test("a lane started from a monitor turn reports to its standalone publication target", async () => {
	const f = await fixture();
	const targetKey = originKey(monitorTargetOrigin);
	const ownerSessionId = await bindPersonaSession(f, rootKey);
	const targetSessionId = await bindPersonaSession(f, targetKey);
	const monitor = createMonitor(f, null, {
		kind: "target",
		target: { origin: monitorTargetOrigin },
	});
	const monitorSessionId = await bindPersonaSession(f, monitor.sessionKey);
	const { value: lane, lines } = await captureParentLog(() =>
		startLane(f, "monitor-publication-target", monitorSessionId),
	);
	expect(lane.error).toBeUndefined();
	expect(lines).toEqual([
		`work_parent_resolved verb=start name=monitor-publication-target source=monitor kind=persona monitor=${monitor.monitorId}`,
	]);
	await settleLane(f, lane.result.opRef, "standalone target result");
	const runtime = f.database.work.workAttemptGet(lane.result.opRef)!;
	expect(runtime.parent).toEqual({ kind: "persona", originKey: targetKey, origin: monitorTargetOrigin });
	const sends = await eventually(
		() => f.port.sends,
		(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
		"monitor publication target report turn",
	);
	const reportSend = sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
	expect(reportSend.sessionId).toBe(targetSessionId);
	expect(reportSend.sessionId).not.toBe(ownerSessionId);
	expect(f.database.inbox.turnRows(reportSend.opRef)).toMatchObject([
		expect.objectContaining({ message_id: runtime.reportId, source: "lane_report", origin_key: targetKey }),
	]);
	await silencePersona(f, reportSend.opRef);
});

test("a lane started from a monitor turn with publication:none suppresses the owner fallback", async () => {
	const f = await fixture();
	await bindPersonaSession(f, rootKey);
	const monitor = createMonitor(f, { origin: monitorTargetOrigin }, { kind: "none" });
	const monitorSessionId = await bindPersonaSession(f, monitor.sessionKey);
	const { value: lane, lines } = await captureParentLog(() =>
		startLane(f, "monitor-publication-none", monitorSessionId),
	);
	expect(lane.error).toBeUndefined();
	expect(lines).toEqual([
		`work_parent_resolved verb=start name=monitor-publication-none source=none kind=none fallback=monitor_publication_none monitor=${monitor.monitorId}`,
	]);
	await settleLane(f, lane.result.opRef, "suppressed result");
	expect(f.database.work.workAttemptGet(lane.result.opRef)).toMatchObject({ parent: null, decision: "no_target" });
	expect(f.database.outbox.rows()).toEqual([]);
	expect(f.port.sends.some((send) => send.text.includes("[Internal report from another Gajae session"))).toBe(false);
});

test("a lane started from a monitor turn with publication:owner routes to the owner target", async () => {
	const f = await fixture();
	await bindPersonaSession(f, rootKey);
	const monitor = createMonitor(f, null, { kind: "owner" });
	const monitorSessionId = await bindPersonaSession(f, monitor.sessionKey);
	const { value: lane, lines } = await captureParentLog(() =>
		startLane(f, "monitor-publication-owner", monitorSessionId),
	);
	expect(lane.error).toBeUndefined();
	expect(lines).toEqual([
		`work_parent_resolved verb=start name=monitor-publication-owner source=monitor kind=persona monitor=${monitor.monitorId}`,
	]);
	await settleLane(f, lane.result.opRef, "owner result");
	expect(f.database.work.workAttemptGet(lane.result.opRef)).toMatchObject({
		parent: { kind: "persona", originKey: rootKey },
	});
	const sends = await eventually(
		() => f.port.sends,
		(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
		"monitor owner publication report turn",
	);
	await silencePersona(
		f,
		sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!.opRef,
	);
});

test("a monitor without a usable target and no ownerTarget records the reason on the no-target line", async () => {
	const f = await fixture({ ownerTarget: false });
	const monitor = createMonitor(f, null);
	const monitorSessionId = await bindPersonaSession(f, monitor.sessionKey);
	const { value: lane, lines } = await captureParentLog(() => startLane(f, "monitor-nowhere", monitorSessionId));
	expect(lines).toEqual([
		`work_parent_resolved verb=start name=monitor-nowhere source=none kind=none fallback=monitor_no_channel_target monitor=${monitor.monitorId}`,
	]);
	await settleLane(f, lane.result.opRef, "nowhere");
	expect(f.database.work.workAttemptGet(lane.result.opRef)).toMatchObject({ parent: null, decision: "no_target" });
});

test("conversation-turn and terminal starts keep their parents next to a monitor with a channel target", async () => {
	const f = await fixture();
	const personaOrigin: OriginRef = { platform: "discord", kind: "channel", conversationId: "chat-room" };
	const personaSessionId = await bindPersonaSession(f, originKey(personaOrigin));
	await bindPersonaSession(f, rootKey);
	createMonitor(f, { origin: monitorTargetOrigin });
	const conversation = await captureParentLog(() => startLane(f, "from-chat", personaSessionId));
	const terminal = await captureParentLog(() => startLane(f, "from-terminal"));
	expect([...conversation.lines, ...terminal.lines]).toEqual([
		"work_parent_resolved verb=start name=from-chat source=session kind=persona",
		"work_parent_resolved verb=start name=from-terminal source=owner kind=persona",
	]);
	await settleLane(f, conversation.value.result.opRef, "chat result");
	await settleLane(f, terminal.value.result.opRef, "terminal result");
	expect(f.database.work.workAttemptGet(conversation.value.result.opRef)!.parent).toMatchObject({
		kind: "persona",
		originKey: originKey(personaOrigin),
	});
	expect(f.database.work.workAttemptGet(terminal.value.result.opRef)!.parent).toMatchObject({
		kind: "persona",
		originKey: rootKey,
	});
	const reports = await eventually(
		() => f.port.sends.filter((send) => send.text.includes("[Internal report from another Gajae session")),
		(items) => items.length === 2,
		"conversation and owner report turns",
	);
	for (const report of reports) await silencePersona(f, report.opRef);
});

test("AC-E work.start from a lane is refused by default before bind, send, or job creation", async () => {
	const f = await fixture();
	const parent = await startLane(f, "parent-lane");
	const binds = f.port.binds.length;
	const sends = f.port.sendAttempts.length;
	const response = await startLane(f, "refused-child", parent.result.sessionId);
	expect(response.error).toMatchObject({
		code: "unauthorized",
		detail: { reasonCode: "nested_lane_forbidden", verb: "start" },
	});
	expect(f.port.binds).toHaveLength(binds);
	expect(f.port.sendAttempts).toHaveLength(sends);
	expect(f.database.work.laneJobJson("lanejob-" + Buffer.from("refused-child").toString("hex"))).toBeUndefined();
});

test("AC-E work.run from a lane is refused before bind or waiter creation", async () => {
	const f = await fixture();
	const parent = await startLane(f, "run-parent");
	const binds = f.port.binds.length;
	const sends = f.port.sendAttempts.length;
	const response = await f.client.request("work.run", {
		name: "run-child",
		text: "response only",
		cwd: f.home,
		callerSessionId: parent.result.sessionId,
	});
	expect(response.error).toMatchObject({
		code: "unauthorized",
		detail: { reasonCode: "nested_lane_forbidden", verb: "run" },
	});
	expect(f.port.binds).toHaveLength(binds);
	expect(f.port.sendAttempts).toHaveLength(sends);
	expect(f.database.work.laneJobJson(`lanejob-${Buffer.from("run-child").toString("hex")}`)).toBeUndefined();
});

test("AC-E allowed nested work.run remains response-only", async () => {
	const f = await fixture({ allowNested: true });
	const parent = await startLane(f, "run-parent");
	const responsePromise = f.client.request("work.run", {
		name: "run-child",
		text: "response only",
		cwd: f.home,
		callerSessionId: parent.result.sessionId,
	});
	await eventually(
		() => f.port.sends,
		(sends) => sends.length === 2,
		"nested run send",
	);
	const run = f.port.sends[1]!;
	f.port.complete(run.opRef, "response result");
	const response = await responsePromise;
	expect(response.error).toBeUndefined();
	expect(response.result.text).toBe("response result");
	expect(f.database.work.workAttemptGet(run.opRef)).toMatchObject({ mode: "run", parent: null, decision: "no_target" });
	expect(f.database.work.laneReportsByParent("run-parent")).toEqual([]);
	expect(f.database.outbox.rows()).toEqual([]);
	expect(chatMessages(f)).toHaveLength(0);
});

test("AC-F no sessions row falls back with one ledger row and one chat.message", async () => {
	const f = await fixture();
	const lane = await startLane(f, "fallback-worker");
	await settleLane(f, lane.result.opRef, "fallback body");
	const runtime = f.database.work.workAttemptGet(lane.result.opRef)!;
	expect(runtime.decision).toBe("fallback");
	expect(f.database.outbox.rows()).toHaveLength(1);
	expect(f.database.outbox.rows()[0]?.delivery_id).toBe(runtime.deliveryId);
	expect(f.database.outbox.rows()[0]?.origin_key).toBe(rootKey);
	await eventually(
		() => chatMessages(f),
		(messages) => messages.length === 1,
		"fallback post",
	);
	expect(chatMessages(f)[0]?.payload.text).toBe("[lane fallback-worker] completed: fallback body");
	await f.client.request("work.status", { name: "fallback-worker" });
	expect(f.database.outbox.rows()).toHaveLength(1);
	expect(chatMessages(f)).toHaveLength(1);
});

test("AC-F conflicting inbound id selects fallback atomically", async () => {
	const f = await fixture();
	await bindPersonaSession(f, rootKey);
	const lane = await startLane(f, "conflict-worker");
	const runtime = f.database.work.workAttemptGet(lane.result.opRef)!;
	expect(
		f.database.transaction((tx) =>
			f.database.inbox.enqueue(tx, {
				messageId: runtime.reportId,
				originKey: rootKey,
				originRefJson: JSON.stringify(rootOrigin),
				body: "conflicting platform id",
				source: "platform",
			}),
		),
	).toBe(true);
	await settleLane(f, lane.result.opRef, "conflict fallback");
	expect(f.database.work.workAttemptGet(lane.result.opRef)?.decision).toBe("fallback");
	expect(f.database.outbox.rows()).toHaveLength(1);
	expect(f.database.outbox.rows()[0]?.delivery_id).toBe(runtime.deliveryId);
	expect(f.database.inbox.pendingOldest(rootKey)).toMatchObject({ message_id: runtime.reportId, source: "platform" });
});

test("AC-F a quarantined nonterminal persona turn rejects report admission", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "quarantined-parent" };
	const key = originKey(origin);
	const f = await fixture({
		ownerTarget: origin,
		channels: { "quarantined-parent": { engagement: "open", audience: "all" } },
	});
	const personaSessionId = await bindPersonaSession(f, key);
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "quarantine-human",
			originKey: key,
			originRefJson: JSON.stringify(origin),
			body: "nonterminal parent turn",
		}),
	);
	f.database.transaction((tx) =>
		f.database.inbox.bindTurn(tx, {
			messageId: "quarantine-human",
			originKey: key,
			epoch: 0,
			opRef: "gw-quarantined-persona-turn",
			sessionId: personaSessionId,
		}),
	);
	f.database.transaction((tx) => f.database.inbox.turnAccept(tx, "gw-quarantined-persona-turn"));
	const raw = new Database(join(f.home, "gateway.db"));
	try {
		raw
			.query("INSERT INTO broker_quarantine(kind, subject_id, cutover_id) VALUES ('inbound', ?, 'test-cutover')")
			.run("quarantine-human");
	} finally {
		raw.close();
	}
	const lane = await startLane(f, "quarantine-worker", personaSessionId);
	await settleLane(f, lane.result.opRef, "held report");
	expect(f.database.work.workAttemptGet(lane.result.opRef)?.decision).toBe("fallback");
	expect(f.database.outbox.rows()).toHaveLength(1);
	expect(f.database.inbox.turnRow("gw-quarantined-persona-turn")).toMatchObject({
		message_id: "quarantine-human",
		turn_state: "accepted",
	});
});

for (const reset of ["/new", "rebindEpoch"] as const) {
	test(`AC-I lane report follows origin after ${reset}`, async () => {
		const f = await fixture({ channels: { "parent-channel": { engagement: "open", audience: "all" } } });
		const persona = await startPersonaTurn(f, rootOrigin, `epoch-human-${reset}`);
		f.port.complete(persona.opRef, "initial response");
		await eventually(
			() => f.database.inbox.turnRow(persona.opRef),
			(row) => row?.turn_state === "done",
			"initial persona turn did not settle",
		);
		const lane = await startLane(f, `epoch-worker-${reset === "/new" ? "new" : "rebind"}`, persona.sessionId);
		if (reset === "/new") {
			const command = await f.client.request("chat.send", {
				origin: rootOrigin,
				text: "/new",
				messageId: `reset-${reset}`,
				engagement: { mentioned: true, group: true, authorId: "human-1" },
			});
			expect(command.error).toBeUndefined();
		} else {
			f.database.transaction((tx) => f.database.bindings.rotateEpoch(tx, rootKey));
		}
		const afterReset = f.database.bindings.getSessionRecord(rootKey)!;
		expect(afterReset.sessionId).toBe("");
		await settleLane(f, lane.result.opRef, "follows origin");
		const reportId = f.database.work.workAttemptGet(lane.result.opRef)!.reportId;
		const internalSend = await eventually(
			() => f.port.sends,
			(sends) => Boolean(sends.find((send) => send.text.includes("[Internal report from another Gajae session"))),
			"report was not sent to the rebound persona session",
		);
		const reportSend = internalSend.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
		expect(reportSend.sessionId).not.toBe(persona.sessionId);
		expect(f.database.bindings.getSessionRecord(rootKey)?.epoch).toBe(afterReset.epoch);
		expect(f.database.inbox.turnRows(reportSend.opRef)).toMatchObject([
			expect.objectContaining({ message_id: reportId, source: "lane_report", origin_key: rootKey }),
		]);
		expect(f.database.work.workAttemptGet(lane.result.opRef)?.decision).toBe("reported");
		await silencePersona(f, reportSend.opRef);
	});
}

test("AC-J closed channel admits an internal report without engagement", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "closed-channel" };
	const key = originKey(origin);
	const f = await fixture({
		ownerTarget: origin,
		channels: { "closed-channel": { engagement: "closed", audience: "all" } },
	});
	await bindPersonaSession(f, key);
	const lane = await startLane(f, "closed-worker");
	await settleLane(f, lane.result.opRef, "closed report");
	const reportId = f.database.work.workAttemptGet(lane.result.opRef)!.reportId;
	const sends = await eventually(
		() => f.port.sends,
		(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
		"closed channel did not admit internal report",
	);
	const reportSend = sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
	expect(f.database.inbox.turnRows(reportSend.opRef)).toMatchObject([
		expect.objectContaining({ message_id: reportId, source: "lane_report", origin_key: key }),
	]);
	expect(f.database.work.workAttemptGet(lane.result.opRef)?.decision).toBe("reported");
	await silencePersona(f, reportSend.opRef);
});

test("AC-J mention-open internal report does not alter botAudience state", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "mention-open-channel" };
	const key = originKey(origin);
	const f = await fixture({
		ownerTarget: origin,
		channels: { "mention-open-channel": { engagement: "mention-open", audience: "all" } },
	});
	await bindPersonaSession(f, key);
	const stateKey = `bot-audience-state:${key}`;
	f.database.core.metaSet(stateKey, JSON.stringify({ admissions: ["existing-human-admission"], count: 1 }));
	const before = f.database.core.metaGet(stateKey);
	const lane = await startLane(f, "mention-open-worker");
	await settleLane(f, lane.result.opRef, "mention-open report");
	const sends = await eventually(
		() => f.port.sends,
		(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
		"mention-open channel did not admit internal report",
	);
	expect(f.database.core.metaGet(stateKey)).toBe(before);
	const reportSend = sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
	await silencePersona(f, reportSend.opRef);
});

test("AC-J chat.send and chat.edit reject internal report ids", async () => {
	const f = await fixture();
	for (const messageId of ["lane-report-forbidden", "monitor-report:forbidden"]) {
		const send = await f.client.request("chat.send", {
			origin: rootOrigin,
			messageId,
			text: "forged internal row",
			engagement: { mentioned: true, group: true, authorId: "human-1" },
		});
		expect(send.error).toMatchObject({ code: "invalid_params" });
		const edit = await f.client.request("chat.edit", {
			origin: rootOrigin,
			messageId,
			text: "forged edit",
			engagement: { mentioned: true, group: true, authorId: "human-1" },
		});
		expect(edit.error).toMatchObject({ code: "invalid_params" });
	}
	expect(f.database.inbox.pendingCount(rootKey)).toBe(0);
	const humanCount = f.database.core.metaGet(`bot-audience-state:${rootKey}`);
	expect(humanCount).toBeUndefined();
});

test("A03 callerSessionId is an untrusted routing hint on the owner-trusted socket", async () => {
	const f = await fixture({ ownerTarget: false });
	const sessionId = crypto.randomUUID();
	const authority = f.database.inspectBrokerAuthority().authority;
	if (!authority) throw new Error("test broker authority missing");
	f.database.transaction((tx) =>
		f.database.bindings.recordOwnedBinding(tx, {
			authority,
			sessionId,
			originKey: rootKey,
			epoch: 0,
			repo: join(f.home, "workspace"),
		}),
	);
	const lane = await startLane(f, "spoofed-route", sessionId);
	await settleLane(f, lane.result.opRef, "untrusted hint result");
	const runtime = f.database.work.workAttemptGet(lane.result.opRef)!;
	expect(runtime.parent).toMatchObject({ kind: "persona", originKey: rootKey });
	expect(runtime.decision).toBe("reported");
	const sends = await eventually(
		() => f.port.sends,
		(items) =>
			items.some(
				(send) => send.sessionId === sessionId && send.text.includes("[Internal report from another Gajae session"),
			),
		"known presented caller id did not route to its persona origin",
	);
	const internalReport = sends.find(
		(send) => send.sessionId === sessionId && send.text.includes("[Internal report from another Gajae session"),
	)!;
	await silencePersona(f, internalReport.opRef);
});

// Issue #435: lane report thread routing for channel root origins
test("AC-435 Slack channel root trigger routes lane report to thread", async () => {
	const slackChannelOrigin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_issue435_slack" };
	const f = await fixture({
		ownerTarget: slackChannelOrigin,
		channels: { "slack:C_issue435_slack": { engagement: "open", audience: "all" } },
	});
	const triggerMessageId = "C_issue435_slack:1700000000.000435";
	const persona = await startPersonaTurn(f, slackChannelOrigin, triggerMessageId);
	const lane = await startLane(f, "ac435-slack-worker", persona.sessionId);
	expect(lane.error).toBeUndefined();
	await settleLane(f, lane.result.opRef, "slack thread result");
	const reportId = f.database.work.workAttemptGet(lane.result.opRef)!.reportId;
	const reportRows = await eventually(
		() => f.database.inbox.turnRows(persona.opRef),
		(rows) => rows.some((row) => row.source === "lane_report" && row.message_id === reportId),
		"lane report row for AC-435 slack",
	);
	const laneReportRow = reportRows.find((row) => row.source === "lane_report" && row.message_id === reportId)!;
	const laneReportOrigin = JSON.parse(laneReportRow.origin_ref_json) as OriginRef;
	expect(laneReportOrigin.kind).toBe("thread");
	expect(laneReportOrigin.platform).toBe("slack");
	expect(laneReportOrigin.conversationId).toBe(triggerMessageId);
	expect(laneReportOrigin.parentId).toBe(slackChannelOrigin.conversationId);
	f.port.complete(persona.opRef, "ack");
});

// A Discord channel message id does not prove that a thread exists.
test("AC-435 Discord channel root trigger keeps the lane report at the channel root", async () => {
	const discordChannelOrigin: OriginRef = { platform: "discord", kind: "channel", conversationId: "discord-ch-435" };
	const f = await fixture({
		ownerTarget: discordChannelOrigin,
		channels: { "discord-ch-435": { engagement: "open", audience: "all" } },
	});
	const triggerMessageId = "discord-trigger-msg-id";
	const persona = await startPersonaTurn(f, discordChannelOrigin, triggerMessageId);
	const lane = await startLane(f, "ac435-discord-worker", persona.sessionId);
	expect(lane.error).toBeUndefined();
	await settleLane(f, lane.result.opRef, "discord thread result");
	const reportId = f.database.work.workAttemptGet(lane.result.opRef)!.reportId;
	const reportRows = await eventually(
		() => f.database.inbox.turnRows(persona.opRef),
		(rows) => rows.some((row) => row.source === "lane_report" && row.message_id === reportId),
		"lane report row for AC-435 discord",
	);
	const laneReportRow = reportRows.find((row) => row.source === "lane_report" && row.message_id === reportId)!;
	const laneReportOrigin = JSON.parse(laneReportRow.origin_ref_json) as OriginRef;
	expect(laneReportOrigin).toEqual(discordChannelOrigin);
	f.port.complete(persona.opRef, "ack");
});

test("AC-455 synthetic lane-report trigger ids stay on the Discord channel origin", () => {
	const discordChannelOrigin: OriginRef = { platform: "discord", kind: "channel", conversationId: "discord-ch-455" };
	const syntheticTriggerMessageId = `lane-report-${"0123456789abcdef".repeat(4)}`;
	const resolvedOriginRefJson = resolveLaneReportOrigin(
		{
			kind: "persona",
			originKey: originKey(discordChannelOrigin),
			origin: discordChannelOrigin,
			triggerMessageId: syntheticTriggerMessageId,
		},
		JSON.stringify(discordChannelOrigin),
	);
	expect(JSON.parse(resolvedOriginRefJson)).toEqual(discordChannelOrigin);
});

test("Discord channel report wakes an idle persona and posts its reply at the channel root", async () => {
	const f = await fixture({ channels: { "parent-channel": { engagement: "open", audience: "all" } } });
	const persona = await startPersonaTurn(f, rootOrigin, "ordinary-channel-message");
	const lane = await startLane(f, "idle-channel-worker", persona.sessionId);
	await silencePersona(f, persona.opRef);
	await settleLane(f, lane.result.opRef, "channel result");
	const reportId = f.database.work.workAttemptGet(lane.result.opRef)!.reportId;
	const sends = await eventually(
		() => f.port.sends,
		(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
		"idle persona report send",
	);
	const reportSend = sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
	const reportRow = f.database.inbox.turnRows(reportSend.opRef).find((row) => row.message_id === reportId)!;
	expect(JSON.parse(reportRow.origin_ref_json)).toEqual(rootOrigin);
	f.port.complete(reportSend.opRef, "channel ack");
	await eventually(
		() => chatMessages(f),
		(items) => items.length === 1,
		"channel reply post",
	);
	expect(chatMessages(f)[0]?.payload.origin).toEqual(rootOrigin);
	expect(chatMessages(f)[0]?.payload.text).toBe("channel ack");
});

for (const visibility of ["public", "private", undefined] as const) {
	test(`Discord ${visibility ?? "unknown"} thread report preserves its admitted origin`, () => {
		const origin: OriginRef = {
			platform: "discord",
			kind: "thread",
			conversationId: "real-thread",
			parentId: "parent-channel",
			...(visibility ? { threadVisibility: visibility } : {}),
		};
		const json = JSON.stringify(origin);
		expect(
			resolveLaneReportOrigin(
				{ kind: "persona", originKey: originKey(origin), origin, triggerMessageId: "thread-message" },
				json,
			),
		).toBe(json);
	});
}

test("Slack channel report rejects a trigger message from a different channel", () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C1" };
	const json = JSON.stringify(origin);
	expect(
		resolveLaneReportOrigin(
			{ kind: "persona", originKey: originKey(origin), origin, triggerMessageId: "C2:1700000000.000001" },
			json,
		),
	).toBe(json);
});

for (const source of ["public", "private", "unknown", "auto-created"] as const) {
	for (const state of ["idle", "idle-at-start", "busy"] as const) {
		test(`Discord ${source} thread work report stays in the same thread with ${state} persona`, async () => {
			const channelId = "parent-channel";
			const threadId = "actual-thread";
			const messageId = "trigger-message";
			const origin =
				source === "auto-created"
					? await maybeCreateThreadOnMention(
							{
								id: messageId,
								content: "<@bot> investigate",
								author: { id: "human-1" },
								channel: { id: channelId },
								startThread: async () => ({ id: threadId }),
							} as Parameters<typeof maybeCreateThreadOnMention>[0],
							{ mentioned: true, group: true, authorId: "human-1" },
							{ platform: "discord", kind: "channel", conversationId: channelId },
							undefined,
							new UnnamedThreads(),
						)
					: discordMessageOrigin({
							author: { id: "human-1" },
							channel: {
								id: threadId,
								parentId: channelId,
								isThread: () => true,
								...(source === "unknown" ? {} : { type: source === "public" ? 11 : 12 }),
							},
						});
			const f = await fixture({ channels: { [channelId]: { engagement: "open", audience: "all" } } });
			// Keep a real channel persona present: selecting it would disclose the report.
			const channelPersona = await startPersonaTurn(f, rootOrigin, "channel-request");
			await silencePersona(f, channelPersona.opRef);
			const persona = await startPersonaTurn(f, origin, messageId);
			if (state === "idle-at-start") await silencePersona(f, persona.opRef);
			const lane = await startLane(f, "thread-worker", persona.sessionId);
			expect(lane.error).toBeUndefined();
			const runtime = f.database.work.workAttemptGet(lane.result.opRef)!;
			expect(runtime.parent).toEqual({
				kind: "persona",
				originKey: originKey(origin),
				origin,
				...(state === "idle-at-start" ? {} : { triggerMessageId: messageId }),
			});
			if (state === "idle") await silencePersona(f, persona.opRef);
			await settleLane(f, lane.result.opRef, "thread-only result");
			let replyOpRef = persona.opRef;
			if (state !== "busy") {
				const sends = await eventually(
					() => f.port.sends,
					(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
					"thread persona wake",
				);
				const reportSend = sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
				expect(reportSend.sessionId).toBe(persona.sessionId);
				replyOpRef = reportSend.opRef;
			}
			const rows = await eventually(
				() => f.database.inbox.turnRows(replyOpRef),
				(items) => items.some((row) => row.message_id === runtime.reportId),
				"thread report inbox row",
			);
			const reportRow = rows.find((row) => row.message_id === runtime.reportId)!;
			expect(reportRow.origin_key).toBe(originKey(origin));
			expect(JSON.parse(reportRow.origin_ref_json)).toEqual(origin);
			if (state === "busy") {
				expect(reportRow.turn_role).toBe("steer");
				expect(f.port.steers).toHaveLength(1);
				expect(f.port.steers[0]?.text).toContain("Internal report that arrived while you were working");
			}
			expect(f.database.inbox.turnRows(channelPersona.opRef).some((row) => row.source === "lane_report")).toBe(false);
			expect(chatMessages(f)).toHaveLength(0);
			f.port.complete(replyOpRef, "thread result acknowledged");
			await eventually(
				() => chatMessages(f),
				(items) => items.length === 1,
				"thread reply delivery",
			);
			const payload = chatMessages(f)[0]!.payload;
			expect(payload.origin).toEqual(origin);
			const fetched: string[] = [];
			const sent: Array<[string, unknown]> = [];
			const confirmed: string[] = [];
			await settleDiscordDelivery(
				{
					request: async <T>(verb: string) => {
						confirmed.push(verb);
						return {} as T;
					},
				},
				{
					channels: {
						fetch: async (id: string) => {
							fetched.push(id);
							return { send: async (body: unknown) => void sent.push([id, body]) };
						},
					},
				},
				payload,
			);
			expect(fetched).toEqual([threadId]);
			expect(sent).toHaveLength(1);
			expect(sent[0]?.[0]).toBe(threadId);
			expect(confirmed).toEqual(["delivery.confirm"]);
		});
	}
}

for (const ownerTarget of [false, rootOrigin] as const) {
	for (const state of ["busy", "idle"] as const) {
		test(`Slack report-woken follow-up keeps channel parent with ${state} persona and ${ownerTarget ? "different" : "no"} owner`, async () => {
			const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_followup" };
			const f = await fixture({
				ownerTarget,
				channels: { "slack:C_followup": { engagement: "open", audience: "all" } },
			});
			const persona = await startPersonaTurn(f, origin, "C_followup:1700000000.000001");
			const lane = await startLane(f, "slack-first", persona.sessionId);
			await silencePersona(f, persona.opRef);
			await settleLane(f, lane.result.opRef, "first report");
			const sends = await eventually(
				() => f.port.sends,
				(items) => items.some((send) => send.text.includes("[Internal report from another Gajae session")),
				"Slack report wake",
			);
			const report = sends.find((send) => send.text.includes("[Internal report from another Gajae session"))!;
			expect(report.sessionId).toBe(persona.sessionId);
			const reportRow = f.database.inbox.turnRow(report.opRef)!;
			expect(JSON.parse(reportRow.origin_ref_json)).toMatchObject({ kind: "thread", parentId: "C_followup" });
			if (state === "idle") await silencePersona(f, report.opRef);
			const followup = await startLane(f, "slack-followup", report.sessionId);
			expect(followup.error).toBeUndefined();
			expect(f.database.work.workAttemptGet(followup.result.opRef)?.parent).toEqual({
				kind: "persona",
				originKey: originKey(origin),
				origin,
				...(state === "busy" ? { triggerMessageId: reportRow.message_id } : {}),
			});
			if (state === "busy") await silencePersona(f, report.opRef);
			await settleLane(f, followup.result.opRef, "[SILENT]");
			const followupRuntime = f.database.work.workAttemptGet(followup.result.opRef)!;
			const followupReport = await eventually(
				() =>
					f.port.sends.find((send) =>
						f.database.inbox.turnRows(send.opRef).some((row) => row.message_id === followupRuntime.reportId),
					),
				Boolean,
				"Slack follow-up silent-end report wake",
			);
			const followupRow = f.database.inbox
				.turnRows(followupReport!.opRef)
				.find((row) => row.message_id === followupRuntime.reportId)!;
			expect(followupRow.body).toContain("lane ended with no text");
			expect(followupRow.body).not.toContain("[SILENT]");
			expect(chatMessages(f)).toHaveLength(0);
			await silencePersona(f, followupReport!.opRef);
		});
	}
}

for (const type of [12, undefined] as const) {
	test(`Discord ${type === 12 ? "private" : "unknown"} thread fallback fails closed when missing`, async () => {
		const origin = discordMessageOrigin({
			author: { id: "human-1" },
			channel: {
				id: "missing-thread",
				parentId: "parent-channel",
				isThread: () => true,
				type,
			},
		});
		const f = await fixture({ channels: { "parent-channel": { engagement: "open", audience: "all" } } });
		const persona = await startPersonaTurn(f, origin, "thread-trigger");
		const lane = await startLane(f, "thread-fallback", persona.sessionId);
		await silencePersona(f, persona.opRef);
		const runtime = f.database.work.workAttemptGet(lane.result.opRef)!;
		// An occupied inbound id refuses report admission and exercises direct fallback delivery.
		f.database.transaction((tx) =>
			f.database.inbox.enqueue(tx, {
				messageId: runtime.reportId,
				originKey: originKey(origin),
				originRefJson: JSON.stringify(origin),
				body: "conflicting platform message",
				source: "platform",
			}),
		);
		await settleLane(f, lane.result.opRef, "private result");
		expect(f.database.work.workAttemptGet(lane.result.opRef)?.decision).toBe("fallback");
		await eventually(
			() => chatMessages(f),
			(items) => items.length === 1,
			"thread fallback delivery",
		);
		const payload = chatMessages(f)[0]!.payload;
		expect(payload.origin).toEqual(origin);
		const fetched: string[] = [];
		const sent: unknown[] = [];
		const settlements: string[] = [];
		await settleDiscordDelivery(
			{
				request: async <T>(verb: string) => {
					settlements.push(verb);
					return {} as T;
				},
			},
			{
				channels: {
					fetch: async (id: string) => {
						fetched.push(id);
						if (id === origin.conversationId) throw Object.assign(new Error("Unknown Channel"), { code: 10003 });
						return { send: async (body: unknown) => void sent.push(body) };
					},
				},
			},
			payload,
		);
		expect(fetched).toEqual([origin.conversationId]);
		expect(sent).toEqual([]);
		expect(settlements).toEqual(["delivery.fail"]);
	});
}

// Issue #924 Ask (1): Lane ending with [SILENT] should reach parent as a report, not suppressed
test("#924 Ask (1): lane ending with [SILENT] delivers a silent-end report to its parent (not chat message)", async () => {
	const origin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-1",
		parentId: "channel-1",
	};
	const f = await fixture({
		ownerTarget: origin,
		channels: { "channel-1": { engagement: "open", audience: "all" } },
	});
	const persona = await startPersonaTurn(f, origin, "silent-lane-trigger");
	const lane = await startLane(f, "silent-worker", persona.sessionId);
	expect(lane.error).toBeUndefined();
	const work = lane.result;
	// Lane ends with [SILENT]
	await settleLane(f, work.opRef, "[SILENT]");
	const runtime = f.database.work.workAttemptGet(work.opRef)!;
	try {
		expect(runtime.decision).toBe("reported");
		expect(runtime.output.disposition).toBe("unavailable");
		expect(runtime.output.knownSilence).toBeNull();
		expect(runtime.output.reportedSilence).toBe(true);
		expect(runtime.output.proof).not.toBeNull();
		// Verify the report reaches the parent as internal lane-report (not chat)
		const reportRow = await eventually(
			() => f.database.inbox.turnRows(persona.opRef),
			(rows) => rows.some((row) => row.source === "lane_report" && row.message_id === runtime.reportId),
			"silent lane report admission",
		);
		expect(reportRow.filter((row) => row.message_id === runtime.reportId)).toMatchObject([
			expect.objectContaining({
				source: "lane_report",
				origin_key: originKey(origin),
				turn_role: "steer",
				turn_state: "done",
			}),
		]);
		// Verify no chat.message was posted (silent reports don't have fallbackPayload)
		const silentReport = reportRow.find((row) => row.message_id === runtime.reportId)!;
		expect(silentReport.body).toContain("lane ended with no text");
		expect(silentReport.body).not.toContain("[SILENT]");
		expect(chatMessages(f)).toHaveLength(0);
	} finally {
		await silencePersona(f, persona.opRef);
	}
});

// Issue #924 Ask (1): Parentless [SILENT] lane is suppressed
test("#924 Ask (1): lane ending with [SILENT] without parent is suppressed (internal only)", async () => {
	const origin: OriginRef = {
		platform: "discord",
		kind: "channel",
		conversationId: "orphan-channel",
	};
	const f = await fixture({
		ownerTarget: false, // No ownerTarget, so report will have no parent
	});
	// Start a lane with no parent (no persona caller)
	const lane = await startLane(f, "orphan-silent-lane");
	expect(lane.error).toBeUndefined();
	const work = lane.result;
	// Lane ends with [SILENT]
	await settleLane(f, work.opRef, "[SILENT]");
	const runtime = f.database.work.workAttemptGet(work.opRef)!;
	// Ask (1) requirement: parentless [SILENT] lane is suppressed
	expect(runtime.decision).toBe("suppressed");
	expect(runtime.output.disposition).toBe("silent");
	expect(runtime.output.knownSilence).not.toBe(null);
	// Verify no report was posted
	const reportRows = f.database.inbox.turnRows(runtime.reportId);
	expect(reportRows).toHaveLength(0);
	f.client.close();
});

// Issue #924 Ask (2): Refuse restart from different conversation while attempt is open
test("#924 Ask (2): refuse work.start from different conversation while attempt is open", async () => {
	const thread1Origin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-1",
		parentId: "channel-1",
	};
	const thread2Origin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-2",
		parentId: "channel-1",
	};
	const f = await fixture({
		ownerTarget: thread1Origin,
		channels: { "channel-1": { engagement: "open", audience: "all" } },
	});
	// First persona (thread-1) starts the lane
	const thread1Persona = await startPersonaTurn(f, thread1Origin, "lane-starter");
	const firstLane = await startLane(f, "ask2-test-lane", thread1Persona.sessionId);
	expect(firstLane.error).toBeUndefined();
	const firstOpRef = firstLane.result.opRef;
	const runtime = f.database.work.workAttemptGet(firstOpRef)!;
	expect(runtime.parent?.kind).toBe("persona");
	if (runtime.parent?.kind !== "persona") throw new Error("parent must be persona");
	expect(runtime.parent.originKey).toBe(originKey(thread1Origin));
	// Attempt is still open
	const laneKey = `work-ask2-test-lane`;
	const openAttempt = f.database.work.workAttemptOpenByLane(laneKey);
	expect(openAttempt?.opRef).toBe(firstOpRef);
	// Different conversation (thread-2) tries to restart - should be refused
	const thread2Persona = await startPersonaTurn(f, thread2Origin, "thread2-requester");
	const secondLane = await startLane(f, "ask2-test-lane", thread2Persona.sessionId);
	// Ask (2) requirement: should be refused with attempt_open_different_origin error
	expect(secondLane.error).toBeDefined();
	expect(secondLane.error?.code).toBe("invalid_params");
	expect(f.database.work.workAttemptOpenByLane(laneKey)?.opRef).toBe(firstOpRef);
	expect(f.database.work.workAttemptGet(firstOpRef)?.parent).toEqual(runtime.parent);
	await settleLane(f, firstOpRef, "original caller result");
	const firstReportRows = await eventually(
		() => f.database.inbox.turnRows(thread1Persona.opRef),
		(rows) => rows.some((row) => row.source === "lane_report" && row.message_id === runtime.reportId),
		"original pinned recipient report after refused restart",
	);
	expect(firstReportRows.find((row) => row.message_id === runtime.reportId)?.origin_key).toBe(originKey(thread1Origin));
	expect(f.database.inbox.turnRows(thread2Persona.opRef).some((row) => row.message_id === runtime.reportId)).toBe(
		false,
	);
	await silencePersona(f, thread1Persona.opRef);
	await silencePersona(f, thread2Persona.opRef);
	expect(secondLane.error?.detail?.reasonCode).toBe("attempt_open_different_origin");
});

// Issue #924 Ask (2): After attempt ends, restart from different conversation reports to new caller
test("#924 Ask (2): after attempt ends, restart from different conversation reports to that conversation", async () => {
	const thread3Origin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-3",
		parentId: "channel-3",
	};
	const thread4Origin: OriginRef = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-4",
		parentId: "channel-3",
	};
	const f = await fixture({
		ownerTarget: thread3Origin,
		channels: { "channel-3": { engagement: "open", audience: "all" } },
	});
	// First persona (thread-3) starts and settles the lane
	const thread3Persona = await startPersonaTurn(f, thread3Origin, "lane-starter-2");
	const firstLane = await startLane(f, "ask2-test-lane-2", thread3Persona.sessionId);
	expect(firstLane.error).toBeUndefined();
	const firstOpRef = firstLane.result.opRef;
	let runtime = f.database.work.workAttemptGet(firstOpRef)!;
	expect(runtime.parent?.kind).toBe("persona");
	if (runtime.parent?.kind !== "persona") throw new Error("parent must be persona");
	const firstParentOriginKey = runtime.parent.originKey;
	expect(firstParentOriginKey).toBe(originKey(thread3Origin));
	// First attempt settles
	await settleLane(f, firstOpRef, "first result");
	runtime = f.database.work.workAttemptGet(firstOpRef)!;
	expect(runtime.decision).toBe("reported");
	// Verify first attempt's report went to thread-3 origin
	const firstReportRows = await eventually(
		() => f.database.inbox.turnRows(thread3Persona.opRef),
		(rows) => rows.some((row) => row.source === "lane_report" && row.message_id === runtime.reportId),
		"first lane report",
	);
	expect(firstReportRows.filter((row) => row.message_id === runtime.reportId)).toMatchObject([
		expect.objectContaining({
			source: "lane_report",
			origin_key: originKey(thread3Origin),
		}),
	]);
	// Different conversation (thread-4) restarts the lane after first attempt ended
	const thread4Persona = await startPersonaTurn(f, thread4Origin, "thread4-requester-2");
	const { value: secondLane, lines: parentLines } = await captureParentLog(() =>
		startLane(f, "ask2-test-lane-2", thread4Persona.sessionId),
	);
	expect(secondLane.error).toBeUndefined();
	expect(parentLines).toContain(
		`work_parent_changed name=ask2-test-lane-2 from=persona:${originKey(thread3Origin)} to=persona:${originKey(thread4Origin)}`,
	);
	const secondOpRef = secondLane.result.opRef;
	expect(secondOpRef).not.toBe(firstOpRef);
	runtime = f.database.work.workAttemptGet(secondOpRef)!;
	// Ask (2) requirement: second attempt should report to thread-4 origin (new caller)
	expect(runtime.parent?.kind).toBe("persona");
	if (runtime.parent?.kind !== "persona") throw new Error("parent must be persona");
	expect(runtime.parent.originKey).toBe(originKey(thread4Origin));
	// Settle the second attempt
	await settleLane(f, secondOpRef, "second result");
	runtime = f.database.work.workAttemptGet(secondOpRef)!;
	// Verify second attempt's report went to thread-4 origin (not thread-3 origin)
	const secondReportRows = await eventually(
		() => f.database.inbox.turnRows(thread4Persona.opRef),
		(rows) => rows.some((row) => row.source === "lane_report" && row.message_id === runtime.reportId),
		"second lane report to thread4",
	);
	expect(secondReportRows.filter((row) => row.message_id === runtime.reportId)).toMatchObject([
		expect.objectContaining({
			source: "lane_report",
			origin_key: originKey(thread4Origin),
		}),
	]);
	// Verify thread-3 persona DID NOT receive the second attempt's report
	const thread3Reports = f.database.inbox.turnRows(thread3Persona.opRef);
	const secondReportInThread3 = thread3Reports.find((row) => row.message_id === runtime.reportId);
	expect(secondReportInThread3).toBeUndefined();
	expect(f.database.work.workAttemptGet(firstOpRef)?.parent).toMatchObject({
		kind: "persona",
		originKey: firstParentOriginKey,
	});
	expect(f.database.work.workAttemptGet(firstOpRef)?.reportId).not.toBe(runtime.reportId);
	expect(f.database.work.workAttemptGet(secondOpRef)?.decision).toBe("reported");
	await silencePersona(f, thread3Persona.opRef);
	await silencePersona(f, thread4Persona.opRef);
});

// Issue #924 Ask (2): Slack channel turns with distinct trigger threads have distinct report destinations.
test("#924 Slack thread parent changes within one channel are logged with trigger identity", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_parent_change" };
	const firstTrigger = "C_parent_change:1700000000.000001";
	const secondTrigger = "C_parent_change:1700000000.000002";
	const firstDestination = originKey({
		platform: "slack",
		kind: "thread",
		conversationId: firstTrigger,
		parentId: origin.conversationId,
	});
	const secondDestination = originKey({
		platform: "slack",
		kind: "thread",
		conversationId: secondTrigger,
		parentId: origin.conversationId,
	});
	const f = await fixture({
		ownerTarget: origin,
		channels: { "slack:C_parent_change": { engagement: "open", audience: "all" } },
	});
	const firstPersona = await startPersonaTurn(f, origin, firstTrigger);
	const firstLane = await startLane(f, "slack-parent-change", firstPersona.sessionId);
	expect(firstLane.error).toBeUndefined();
	expect(f.database.work.workAttemptGet(firstLane.result.opRef)?.parent).toEqual({
		kind: "persona",
		originKey: originKey(origin),
		origin,
		triggerMessageId: firstTrigger,
	});
	await silencePersona(f, firstPersona.opRef);
	await settleLane(f, firstLane.result.opRef, "first slack result");
	const firstReport = await eventually(
		() => f.port.sends.find((send) => send.text.includes("[Internal report from another Gajae session")),
		Boolean,
		"first Slack parent report wake",
	);
	await silencePersona(f, firstReport!.opRef);
	const secondPersona = await startPersonaTurn(f, origin, secondTrigger);
	const { value: secondLane, lines: parentLines } = await captureParentLog(() =>
		startLane(f, "slack-parent-change", secondPersona.sessionId),
	);
	expect(secondLane.error).toBeUndefined();
	expect(parentLines).toContain(
		`work_parent_changed name=slack-parent-change from=persona:${firstDestination} to=persona:${secondDestination}`,
	);
	expect(f.database.work.workAttemptGet(secondLane.result.opRef)?.parent).toEqual({
		kind: "persona",
		originKey: originKey(origin),
		origin,
		triggerMessageId: secondTrigger,
	});
	await silencePersona(f, secondPersona.opRef);
});

test("#924 processed silent Slack lane report keeps channel session origin aligned for idle reset", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_idle_reset" };
	const key = originKey(origin);
	const f = await fixture({
		ownerTarget: origin,
		channels: { "slack:C_idle_reset": { engagement: "open", audience: "all" } },
	});
	const persona = await startPersonaTurn(f, origin, "C_idle_reset:1700000000.000001");
	const lane = await startLane(f, "slack-idle-reset", persona.sessionId);
	expect(lane.error).toBeUndefined();
	await silencePersona(f, persona.opRef);
	const runtime = (await settleLane(f, lane.result.opRef, "[SILENT]"))!;
	expect(runtime.decision).toBe("reported");
	const reportSend = await eventually(
		() =>
			f.port.sends.find((send) =>
				f.database.inbox.turnRows(send.opRef).some((row) => row.message_id === runtime.reportId),
			),
		Boolean,
		"Slack silent lane report wake",
	);
	const reportRow = f.database.inbox.turnRows(reportSend!.opRef).find((row) => row.message_id === runtime.reportId)!;
	expect(reportRow.origin_key).toBe(key);
	expect(JSON.parse(reportRow.origin_ref_json)).toMatchObject({ kind: "thread", parentId: "C_idle_reset" });
	f.port.complete(reportSend!.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(reportSend!.opRef),
		(row) => row?.turn_state === "done",
		"processed Slack silent lane report turn",
	);
	const sessionRow = f.database.bindings.sessionIdentityRows().find((row) => row.origin_key === key)!;
	expect(JSON.parse(sessionRow.origin_ref_json!)).toEqual(origin);
	const resets: Array<{ key: string; originRefJson: string }> = [];
	const rotated = await sweepIdleSessions(
		{
			config: { sessions: { idleResetMs: 60_000 } },
			personaSessions: {
				state: () => "idle",
				reset: async (resetKey: string, originRefJson: string) => {
					resets.push({ key: resetKey, originRefJson });
				},
			},
		} as never,
		f.database,
		Date.now() + 24 * 60 * 60 * 1000,
	);
	expect(rotated).toContain(key);
	expect(resets).toContainEqual({ key, originRefJson: JSON.stringify(origin) });
});

test("a tool-using reply is rewritten from the held text without replaying the trigger", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-tool-rewrite-source" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "ko-tool-rewrite-source": { engagement: "open" as const, audience: "all" as const } },
	});
	const trigger = "한국어로 작업하고 결과를 알려 주세요.";
	const persona = await startPersonaTurn(f, origin, "ko-tool-rewrite-human", trigger);
	f.port.emitTool(persona.sessionId, { toolName: "bash" });
	f.port.emitToolEnd(persona.sessionId, "bash");
	await Bun.sleep(10);
	const heldReply = "修正内容と判定結果の独立確認も始めました。";
	f.port.complete(persona.opRef, heldReply);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request for tool-using turn",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	expect(rewrite.text).toContain(heldReply);
	expect(rewrite.text).not.toContain(trigger);
	expect(rewrite.text).toContain("Conversation language: Korean (ko)");
	f.port.complete(rewrite.opRef, "수정 내용과 판정 결과를 확인했습니다.");
	await eventually(
		() => chatMessages(f),
		(messages) => messages.some((message) => message.payload.text === "수정 내용과 판정 결과를 확인했습니다."),
		"rewritten Korean reply after tool use",
	);
	expect(chatMessages(f).map((message) => message.payload.text)).toEqual(["수정 내용과 판정 결과를 확인했습니다."]);
});

test("new messages stay pending instead of steering into a rewrite-only turn", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-steer-source" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "ko-rewrite-steer-source": { engagement: "open" as const, audience: "all" as const } },
	});
	const persona = await startPersonaTurn(f, origin, "ko-rewrite-steer-human", "한국어로 보고해 주세요.");
	f.port.complete(persona.opRef, "修正内容と判定結果の独立確認も始めました。");
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	const sendsBeforeSecond = f.port.sends.length;
	const second = await f.client.request("chat.send", {
		origin,
		messageId: "ko-rewrite-steer-next",
		text: "두 번째 요청도 처리해 주세요.",
		engagement: { mentioned: true, group: true, authorId: "human-1", authorName: "Alice" },
	});
	expect(second.error).toBeUndefined();
	await Bun.sleep(50);
	expect(f.port.steers).toHaveLength(0);
	expect(f.port.sends).toHaveLength(sendsBeforeSecond);
	f.port.complete(rewrite.opRef, "확인했습니다.");
	const secondSend = await eventually(
		() => f.port.sends.at(-1),
		(send) => f.port.sends.length > sendsBeforeSecond && send?.text.includes("두 번째 요청도 처리해 주세요.") === true,
		"second request dispatched after the rewrite",
	);
	expect(secondSend!.opRef).not.toBe(rewrite.opRef);
	expect(secondSend!.disableTools).toBeUndefined();
	f.port.complete(secondSend!.opRef, "두 번째 요청도 확인했습니다.");
	await eventually(
		() => chatMessages(f),
		(messages) => messages.some((message) => message.payload.text === "두 번째 요청도 확인했습니다."),
		"second reply after the rewrite",
	);
});

test("a /new during a rewrite keeps tools isolated until the retired operation terminates", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-new-source" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "ko-rewrite-new-source": { engagement: "open" as const, audience: "all" as const } },
	});
	const persona = await startPersonaTurn(f, origin, "ko-rewrite-new-human", "한국어로 보고해 주세요.");
	f.port.complete(persona.opRef, "修正内容と判定結果の独立確認も始めました。");
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	expect(rewrite.disableTools).toBe(true);
	const reset = await f.client.request("chat.send", {
		origin,
		messageId: "ko-rewrite-new-reset",
		text: "/new",
		engagement: { mentioned: true, group: true, authorId: "human-1", authorName: "Alice" },
	});
	expect(reset.error).toBeUndefined();
	// The retired turn reconciles status while the host operation is still in flight;
	// its rewrite-only tool isolation must stay in place until that operation ends.
	await eventually(
		() => f.port.statusReads,
		(reads) => reads.some((read) => read.opRef === rewrite.opRef),
		"retired rewrite status reconciliation",
	);
	expect(f.port.toolRestores).toEqual([]);
	await Bun.sleep(50);
	expect(f.port.toolRestores).toEqual([]);
	f.port.complete(rewrite.opRef, "확인했습니다.");
	const restores = await eventually(
		() => f.port.toolRestores,
		(items) => items.some((restore) => restore.sessionId === rewrite.sessionId),
		"retired rewrite tool isolation release",
	);
	expect(restores.filter((restore) => restore.sessionId === rewrite.sessionId)).toHaveLength(1);
});

test("a rewrite with fewer parts keeps threading without appending rejected prose", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_TWO" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "slack:C_REWRITE_TWO": { engagement: "open" as const, audience: "all" as const } },
	});
	const persona = await startPersonaTurn(f, origin, "1700000000.000800", "한국어로 보고해 주세요.");
	f.port.complete(
		persona.opRef,
		"[REPLY:1700000000.000801] 修正内容を確認しました。\n[BREAK]\n[REPLY:1700000000.000802] 追加の確認も必要です。",
	);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"two-target rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	f.port.complete(rewrite.opRef, "수정 내용을 확인했습니다.");
	const sourceMessages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_TWO"),
		(messages) => messages.some((message) => message.payload.text === "수정 내용을 확인했습니다."),
		"rewritten reply with preserved threading",
	);
	const corrected = sourceMessages.filter((message) => message.payload.text === "수정 내용을 확인했습니다.");
	expect(corrected).toHaveLength(1);
	expect(corrected[0]!.payload.replyToMessageId).toBe("1700000000.000801");
	expect(
		sourceMessages.some(
			(message) =>
				String(message.payload.text ?? "").includes("追加の確認も必要です。") ||
				message.payload.text === KO_CATALOG["reply.withheld.language"],
		),
	).toBe(false);
});

test("a rewrite that still violates the language guard delivers the held answer with a localized note", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-fallback-source" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "ko-rewrite-fallback-source": { engagement: "open" as const, audience: "all" as const } },
	});
	const held = "修正内容と判定結果の独立確認も始めました。";
	const persona = await startPersonaTurn(f, origin, "ko-rewrite-fallback-human", "한국어로 보고해 주세요.");
	f.port.complete(persona.opRef, held);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	f.port.complete(rewrite.opRef, "確認はまだ終わっていません。");
	const messages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "ko-rewrite-fallback-source"),
		(items) => items.some((message) => typeof message.payload.text === "string"),
		"held answer with localized fallback note",
	);
	const text = messages.find((message) => typeof message.payload.text === "string")!.payload.text as string;
	expect(text).toContain(held);
	expect(text).toContain(KO_CATALOG["reply.language_rewrite_failed"]);
	expect(text).not.toContain("確認はまだ終わっていません。");
	expect(messages.filter((message) => message.payload.text === held)).toHaveLength(0);
	expect(f.port.sends.filter((send) => send.text.includes("Rewrite that reply now in Korean only"))).toHaveLength(1);
});

test("a failed rewrite turn delivers the held answer with a localized note", async () => {
	const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "ko-rewrite-error-source" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "ko-rewrite-error-source": { engagement: "open" as const, audience: "all" as const } },
	});
	const held = "修正内容と判定結果の独立確認も始めました。";
	const persona = await startPersonaTurn(f, origin, "ko-rewrite-error-human", "한국어로 보고해 주세요.");
	f.port.complete(persona.opRef, held);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	f.port.fail(rewrite.opRef, "scripted rewrite failure", { code: "invalid_input" });
	const messages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "ko-rewrite-error-source"),
		(items) => items.some((message) => typeof message.payload.text === "string"),
		"held answer after failed rewrite",
	);
	const text = messages.find((message) => typeof message.payload.text === "string")!.payload.text as string;
	expect(text).toContain(held);
	expect(text).toContain(KO_CATALOG["reply.language_rewrite_failed"]);
});

test("a failed rewrite fallback keeps each local reply part and its reply target around a POST", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_PARTS_SOURCE" };
	const postTarget: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_PARTS_POST" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"slack:C_REWRITE_PARTS_SOURCE": { engagement: "open" as const, audience: "all" as const },
			"slack:C_REWRITE_PARTS_POST": { engagement: "open" as const, audience: "all" as const },
		},
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "1700000000.000950",
			originKey: originKey(postTarget),
			originRefJson: JSON.stringify(postTarget),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "1700000000.000900", "한국어로 보고해 주세요.");
	f.port.complete(
		persona.opRef,
		[
			"[REPLY:1700000000.000901] 修正内容を確認しました。",
			`[POST:${originKey(postTarget)}] 중간 보고입니다. [POSTDONE]`,
			"[REPLY:1700000000.000902] 追加の確認も必要です。",
		].join("\n[BREAK]\n"),
	);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	f.port.fail(rewrite.opRef, "scripted rewrite failure", { code: "invalid_input" });
	const sourceMessages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_PARTS_SOURCE"),
		(messages) => messages.filter((message) => typeof message.payload.text === "string").length >= 2,
		"both held local replies after failed rewrite",
	);
	const local = sourceMessages.filter((message) => typeof message.payload.text === "string");
	expect(local).toHaveLength(2);
	expect(local[0]!.payload).toMatchObject({ replyToMessageId: "1700000000.000901" });
	expect(local[1]!.payload).toMatchObject({ replyToMessageId: "1700000000.000902" });
	expect(local[0]!.payload.text).toContain("修正内容を確認しました。");
	expect(local[0]!.payload.text).not.toContain("追加の確認も必要です。");
	expect(local[1]!.payload.text).toContain("追加の確認も必要です。");
	expect(local[1]!.payload.text).toContain(KO_CATALOG["reply.language_rewrite_failed"]);
	expect(local.some((message) => /\[REPLY:/.test(String(message.payload.text)))).toBe(false);
	await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_PARTS_POST"),
		(messages) => messages.some((message) => message.payload.text === "중간 보고입니다."),
		"POST delivery from failed rewrite fallback",
	);
	expect(f.port.sends.filter((send) => send.text.includes("Rewrite that reply now in Korean only"))).toHaveLength(1);
});

test("a successful rewrite keeps each local reply target around a POST", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_SUCCESS_PARTS_SOURCE" };
	const postTarget: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_SUCCESS_PARTS_POST" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"slack:C_REWRITE_SUCCESS_PARTS_SOURCE": { engagement: "open" as const, audience: "all" as const },
			"slack:C_REWRITE_SUCCESS_PARTS_POST": { engagement: "open" as const, audience: "all" as const },
		},
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "1700000000.000990",
			originKey: originKey(postTarget),
			originRefJson: JSON.stringify(postTarget),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "1700000000.000980", "한국어로 보고해 주세요.");
	f.port.complete(
		persona.opRef,
		[
			"[REPLY:1700000000.000981] 修正内容を確認しました。",
			`[POST:${originKey(postTarget)}] 중간 보고입니다. [POSTDONE]`,
			"[REPLY:1700000000.000982] 追加の確認も必要です。",
		].join("\n[BREAK]\n"),
	);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	const rewrittenParts = ["수정 내용을 확인했습니다.", "추가 확인도 필요합니다."];
	f.port.complete(rewrite.opRef, rewrittenParts.join("\n[BREAK]\n"));
	const sourceMessages = await eventually(
		() =>
			chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_SUCCESS_PARTS_SOURCE"),
		(messages) => messages.filter((message) => typeof message.payload.text === "string").length >= 2,
		"both rewritten local replies",
	);
	const local = sourceMessages.filter((message) => typeof message.payload.text === "string");
	expect(local).toHaveLength(2);
	expect(local.map((message) => message.payload.text)).toEqual(rewrittenParts);
	expect(local.map((message) => message.payload.replyToMessageId)).toEqual(["1700000000.000981", "1700000000.000982"]);
	await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_SUCCESS_PARTS_POST"),
		(messages) => messages.some((message) => message.payload.text === "중간 보고입니다."),
		"POST delivery from successful rewrite",
	);
	expect(f.port.sends.filter((send) => send.text.includes("Rewrite that reply now in Korean only"))).toHaveLength(1);
});

test("a rewrite prompt preserves local reply boundaries around a POST", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_PROMPT_PARTS_SOURCE" };
	const postTarget: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_PROMPT_PARTS_POST" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"slack:C_REWRITE_PROMPT_PARTS_SOURCE": { engagement: "open" as const, audience: "all" as const },
			"slack:C_REWRITE_PROMPT_PARTS_POST": { engagement: "open" as const, audience: "all" as const },
		},
	});
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: "1700000000.001080",
			originKey: originKey(postTarget),
			originRefJson: JSON.stringify(postTarget),
			body: "한국어로 부탁해요.",
		}),
	);
	const persona = await startPersonaTurn(f, origin, "1700000000.001070", "한국어로 보고해 주세요.");
	const rejectedParts = [
		"[REPLY:1700000000.001071] 修正内容を確認しました。",
		"[REPLY:1700000000.001072] 追加の確認も必要です。",
	];
	f.port.complete(
		persona.opRef,
		[rejectedParts[0], `[POST:${originKey(postTarget)}] 중간 보고입니다. [POSTDONE]`, rejectedParts[1]].join(
			"\n[BREAK]\n",
		),
	);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	const heldInput = rewrite.text.slice(rewrite.text.indexOf("<<<\n") + 4, rewrite.text.lastIndexOf("\n>>>"));
	expect(heldInput).toBe(rejectedParts.join("\n[BREAK]\n"));
	const rewritten = heldInput
		.replace("修正内容を確認しました。", "수정 내용을 확인했습니다.")
		.replace("追加の確認も必要です。", "추가 확인도 필요합니다.");
	f.port.complete(rewrite.opRef, rewritten);
	const sourceMessages = await eventually(
		() =>
			chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_PROMPT_PARTS_SOURCE"),
		(messages) => messages.filter((message) => typeof message.payload.text === "string").length >= 2,
		"both rewritten local replies",
	);
	const local = sourceMessages.filter((message) => typeof message.payload.text === "string");
	expect(local).toHaveLength(2);
	expect(local.map((message) => [message.payload.text, message.payload.replyToMessageId])).toEqual([
		["수정 내용을 확인했습니다.", "1700000000.001071"],
		["추가 확인도 필요합니다.", "1700000000.001072"],
	]);
	await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_PROMPT_PARTS_POST"),
		(messages) => messages.some((message) => message.payload.text === "중간 보고입니다."),
		"POST delivery from successful rewrite",
	);
	expect(f.port.sends.filter((send) => send.text.includes("Rewrite that reply now in Korean only"))).toHaveLength(1);
});

test("a language-guard rewrite preserves held files, POST, HANDOFF, reply target and reaction exactly once", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_CARRY_SOURCE" };
	const postTarget: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_CARRY_POST" };
	const handoffTarget: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_CARRY_HANDOFF" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"slack:C_CARRY_SOURCE": { engagement: "open" as const, audience: "all" as const },
			"slack:C_CARRY_POST": { engagement: "open" as const, audience: "all" as const },
			"slack:C_CARRY_HANDOFF": { engagement: "open" as const, audience: "all" as const },
		},
	});
	await mkdir(join(f.home, "workspace"), { recursive: true });
	const attachment = join(f.home, "workspace", "carry-report.txt");
	await writeFile(attachment, "report");
	for (const [targetOrigin, messageId] of [
		[postTarget, "1700000000.000200"],
		[handoffTarget, "1700000000.000300"],
	] as const) {
		const seed = await startPersonaTurn(f, targetOrigin, messageId, "한국어로 부탁해요.");
		f.port.complete(seed.opRef, "[SILENT]");
		await eventually(
			() => f.database.inbox.turnRow(seed.opRef)?.turn_state,
			(state) => state === "done",
			"target language seed turn",
		);
	}
	const persona = await startPersonaTurn(f, origin, "1700000000.000100", "한국어로 보고해 주세요.");
	f.port.emitTool(persona.sessionId, { toolName: "bash" });
	f.port.emitToolEnd(persona.sessionId, "bash");
	await Bun.sleep(10);
	const held = [
		"[REACT:👍]",
		"[REPLY:1700000000.000001]",
		"修正内容と判定結果の独立確認も始めました。",
		"",
		`MEDIA:${attachment}`,
		"",
		`[POST:${originKey(postTarget)}] 중간에만 쓴 보고 [POSTDONE]`,
		"",
		`[HANDOFF:${originKey(handoffTarget)}] 한국어로 넘길 작업입니다. [HANDOFFDONE]`,
	].join("\n");
	f.port.complete(persona.opRef, held);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	expect(rewrite.text).toContain("修正内容と判定結果の独立確認も始めました。");
	expect(rewrite.text).not.toContain("한국어로 보고해 주세요.");
	expect(rewrite.disableTools).toBe(true);
	f.port.complete(rewrite.opRef, "수정 내용과 판정 결과를 확인했습니다.");
	const sourceMessages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_CARRY_SOURCE"),
		(messages) =>
			messages.some((message) => message.payload.text === "수정 내용과 판정 결과를 확인했습니다.") &&
			messages.some((message) => message.payload.file !== undefined) &&
			messages.some((message) => message.payload.reaction !== undefined),
		"carried source deliveries",
	);
	const finalText = sourceMessages.filter(
		(message) => message.payload.text === "수정 내용과 판정 결과를 확인했습니다.",
	);
	expect(finalText).toHaveLength(1);
	expect(finalText[0]!.payload.replyToMessageId).toBe("1700000000.000001");
	await eventually(
		() => f.port.toolRestores,
		(restores) => restores.some((restore) => restore.sessionId === rewrite.sessionId),
		"rewrite tool isolation was not restored",
	);
	expect(sourceMessages.filter((message) => message.payload.file !== undefined)).toHaveLength(1);
	expect(
		sourceMessages.filter(
			(message) => message.payload.reaction !== undefined && message.payload.reaction.emoji === "👍",
		),
	).toHaveLength(1);
	const postMessages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_CARRY_POST"),
		(messages) => messages.some((message) => message.payload.text === "중간에만 쓴 보고"),
		"carried POST delivery",
	);
	expect(postMessages.filter((message) => message.payload.text === "중간에만 쓴 보고")).toHaveLength(1);
	const handoffSend = (
		await eventually(
			() => f.port.sends,
			(sends) =>
				sends.some(
					(send) =>
						send.text.includes("[Handoff note from the source session]") &&
						send.text.includes("한국어로 넘길 작업입니다."),
				),
			"carried HANDOFF send",
		)
	).find((send) => send.text.includes("[Handoff note from the source session]"))!;
	expect(
		f.port.sends.filter(
			(send) =>
				send.text.includes("[Handoff note from the source session]") && send.text.includes("한국어로 넘길 작업입니다."),
		),
	).toHaveLength(1);
	f.port.complete(handoffSend.opRef, "[SILENT]");
	await eventually(
		() => f.database.inbox.turnRow(handoffSend.opRef)?.turn_state,
		(state) => state === "done",
		"handoff target turn",
	);
});

test("a silent language-guard rewrite still flushes the held reaction", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_SILENT_SOURCE" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"slack:C_SILENT_SOURCE": { engagement: "open" as const, audience: "all" as const },
		},
	});
	const persona = await startPersonaTurn(f, origin, "1700000000.000700", "한국어로 보고해 주세요.");
	f.port.emitTool(persona.sessionId, { toolName: "bash" });
	f.port.emitToolEnd(persona.sessionId, "bash");
	await Bun.sleep(10);
	f.port.complete(persona.opRef, "[REACT:👍]\n修正内容と判定結果の独立確認も始めました。");
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	f.port.complete(rewrite.opRef, "[SILENT]");
	const sourceMessages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_SILENT_SOURCE"),
		(messages) => messages.some((message) => message.payload.reaction?.emoji === "👍"),
		"held reaction after silent rewrite",
	);
	expect(sourceMessages.filter((message) => message.payload.reaction?.emoji === "👍")).toHaveLength(1);
	expect(
		sourceMessages.filter(
			(message) => message.payload.reaction === undefined && typeof message.payload.text === "string",
		),
	).toHaveLength(0);
});

test("held language-guard payloads survive a gateway restart before the rewrite finishes", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_RESTART_SOURCE" };
	const postTarget: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_RESTART_POST" };
	const handoffTarget: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_RESTART_HANDOFF" };
	let fastForward = false;
	let fastForwardOffset = 0;
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"slack:C_RESTART_SOURCE": { engagement: "open" as const, audience: "all" as const },
			"slack:C_RESTART_POST": { engagement: "open" as const, audience: "all" as const },
			"slack:C_RESTART_HANDOFF": { engagement: "open" as const, audience: "all" as const },
		},
		personaNow: () => {
			if (fastForward) fastForwardOffset += 5_000;
			return Date.now() + fastForwardOffset;
		},
	});
	await mkdir(join(f.home, "workspace"), { recursive: true });
	const attachment = join(f.home, "workspace", "restart-report.txt");
	await writeFile(attachment, "report");
	for (const [targetOrigin, messageId] of [
		[postTarget, "1700000000.000500"],
		[handoffTarget, "1700000000.000600"],
	] as const) {
		const seed = await startPersonaTurn(f, targetOrigin, messageId, "한국어로 부탁해요.");
		f.port.complete(seed.opRef, "[SILENT]");
		await eventually(
			() => f.database.inbox.turnRow(seed.opRef)?.turn_state,
			(state) => state === "done",
			"target language seed turn",
		);
	}
	const persona = await startPersonaTurn(f, origin, "1700000000.000400", "한국어로 보고해 주세요.");
	f.port.emitTool(persona.sessionId, { toolName: "bash" });
	f.port.emitToolEnd(persona.sessionId, "bash");
	await Bun.sleep(10);
	f.port.complete(
		persona.opRef,
		[
			"[REACT:👍]",
			"[REPLY:1700000000.000401]",
			"修正内容と判定結果の独立確認も始めました。",
			"",
			`MEDIA:${attachment}`,
			"",
			`[POST:${originKey(postTarget)}] 중간에만 쓴 보고 [POSTDONE]`,
			"",
			`[HANDOFF:${originKey(handoffTarget)}] 한국어로 넘길 작업입니다. [HANDOFFDONE]`,
		].join("\n"),
	);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;

	fastForward = true;
	f.client.close();
	await f.server.stop();
	const reopened = await Store.open(join(f.home, "gateway.db"));
	const sourceSession = reopened.bindings.getSessionRecord(originKey(origin));
	if (!sourceSession) throw new Error("source session binding missing after restart");
	const restartedPort = new ScriptedSessionPort({
		onBind: (input) => {
			const known = reopened.bindings.getSessionRecord(input.originKey);
			return known?.epoch === input.epoch && known.sessionId ? known.sessionId : crypto.randomUUID();
		},
	});
	const workspace = await realpath(join(f.home, "workspace"));
	for (const target of [origin, postTarget, handoffTarget]) {
		const known = reopened.bindings.getSessionRecord(originKey(target));
		if (known) restartedPort.setSessionState(known.sessionId, { live: true, repo: workspace });
	}
	restartedPort.seedOperation(
		rewrite.opRef,
		sourceSession.sessionId,
		"terminal_ok",
		"수정 내용과 판정 결과를 확인했습니다.",
	);
	attachTestBrokerOwnership(reopened, restartedPort, join(f.home, "agent"));
	const restartedServer = await startUnixServer({
		config: f.config,
		database: reopened,
		sessionPort: restartedPort,
		onStop: () => reopened.close(),
	});
	const restartedClient = await connect(f.config.socketPath);
	await Bun.sleep(10);
	const oldIndex = fixtures.indexOf(f);
	if (oldIndex >= 0) fixtures.splice(oldIndex, 1);
	const restartedFixture = {
		home: f.home,
		server: restartedServer,
		database: reopened,
		port: restartedPort,
		client: restartedClient,
		config: f.config,
	};
	fixtures.push(restartedFixture);
	const restartedMessages = () =>
		restartedClient.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message") as Array<{
			payload: {
				origin: OriginRef;
				text?: string;
				replyToMessageId?: string;
				file?: unknown;
				reaction?: { emoji?: string };
			};
		}>;
	const sourceMessages = await eventually(
		() => restartedMessages().filter((message) => message.payload.origin.conversationId === "C_RESTART_SOURCE"),
		(messages) =>
			messages.some((message) => message.payload.text === "수정 내용과 판정 결과를 확인했습니다.") &&
			messages.some((message) => message.payload.file !== undefined) &&
			messages.some((message) => message.payload.reaction !== undefined),
		"recovered carried source deliveries",
	);
	const finalText = sourceMessages.filter(
		(message) => message.payload.text === "수정 내용과 판정 결과를 확인했습니다.",
	);
	expect(finalText).toHaveLength(1);
	expect(finalText[0]!.payload.replyToMessageId).toBe("1700000000.000401");
	expect(sourceMessages.filter((message) => message.payload.file !== undefined)).toHaveLength(1);
	expect(
		sourceMessages.filter(
			(message) => message.payload.reaction !== undefined && message.payload.reaction.emoji === "👍",
		),
	).toHaveLength(1);
	const postMessages = await eventually(
		() => restartedMessages().filter((message) => message.payload.origin.conversationId === "C_RESTART_POST"),
		(messages) => messages.some((message) => message.payload.text === "중간에만 쓴 보고"),
		"recovered carried POST",
	);
	expect(postMessages.filter((message) => message.payload.text === "중간에만 쓴 보고")).toHaveLength(1);
	const handoffSend = (
		await eventually(
			() => restartedPort.sends,
			(sends) =>
				sends.some(
					(send) =>
						send.text.includes("[Handoff note from the source session]") &&
						send.text.includes("한국어로 넘길 작업입니다."),
				),
			"recovered carried HANDOFF",
		)
	).find((send) => send.text.includes("[Handoff note from the source session]"))!;
	restartedPort.complete(handoffSend.opRef, "[SILENT]");
	await eventually(
		() => reopened.inbox.turnRow(handoffSend.opRef)?.turn_state,
		(state) => state === "done",
		"recovered handoff target turn",
	);
}, 20_000);

test("a rewrite retried after an attach failure keeps its held context and reply protocol", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_RETRY" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "slack:C_REWRITE_RETRY": { engagement: "open" as const, audience: "all" as const } },
	});
	const priorMessageId = "1700000000.000910";
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: priorMessageId,
			originKey: originKey(origin),
			originRefJson: JSON.stringify(origin),
			body: "이전 대화 맥락입니다.",
		}),
	);
	const originalAttach = f.port.attachTail.bind(f.port);
	let rewriteAttachFailures = 0;
	f.port.attachTail = async (input) => {
		if (
			rewriteAttachFailures === 0 &&
			f.database.core.metaKeysInRange("held-context:", "held-context:\uffff").length > 0
		) {
			rewriteAttachFailures += 1;
			throw new Error("scripted rewrite attach failure");
		}
		return await originalAttach(input);
	};
	const persona = await startPersonaTurn(f, origin, "1700000000.000911", "한국어로 보고해 주세요.");
	f.port.complete(persona.opRef, `[REACT:👍]\n[REPLY:${priorMessageId}] 修正内容と判定結果を独立に確認しました。`);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"retried rewrite send",
			2000,
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	expect(rewriteAttachFailures).toBe(1);
	expect(f.database.core.metaKeysInRange("held-context:", "held-context:\uffff")).toEqual([
		`held-context:${rewrite.opRef}`,
	]);
	expect(f.database.core.metaGet(`held-context:${rewrite.opRef}`)).toBeDefined();
	f.port.complete(rewrite.opRef, "수정 내용과 판정 결과를 확인했습니다.");
	const messages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_RETRY"),
		(items) =>
			items.some((message) => message.payload.text === "수정 내용과 판정 결과를 확인했습니다.") &&
			items.some((message) => message.payload.reaction?.emoji === "👍"),
		"retried rewrite deliveries",
	);
	const finalMessage = messages.find((message) => message.payload.text === "수정 내용과 판정 결과를 확인했습니다.")!;
	expect(finalMessage.payload.replyToMessageId).toBe(priorMessageId);
	expect(messages.filter((message) => message.payload.reaction?.emoji === "👍")).toHaveLength(1);
	await eventually(
		() => f.database.inbox.turnRow(rewrite.opRef)?.turn_state,
		(state) => state === "done",
		"retried rewrite turn settled",
	);
	expect(f.database.inbox.contextDiagnostics(originKey(origin)).unread).toBe(0);
}, 10_000);

test("an epoch-rotating rewrite retry carries held state to the fresh epoch's retry op-ref", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_EPOCH_RETRY" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"slack:C_REWRITE_EPOCH_RETRY": { engagement: "open" as const, audience: "all" as const },
		},
	});
	await mkdir(join(f.home, "workspace"), { recursive: true });
	const attachment = join(f.home, "workspace", "rewrite-epoch-report.txt");
	await writeFile(attachment, "report");
	const priorMessageId = "1700000000.000940";
	f.database.transaction((tx) =>
		f.database.inbox.enqueue(tx, {
			messageId: priorMessageId,
			originKey: originKey(origin),
			originRefJson: JSON.stringify(origin),
			body: "이전 대화 맥락입니다.",
		}),
	);
	const originalAttach = f.port.attachTail.bind(f.port);
	let rewriteAttachFailures = 0;
	f.port.attachTail = async (input) => {
		if (
			rewriteAttachFailures === 0 &&
			f.database.core.metaKeysInRange("held-context:", "held-context:\uffff").length > 0
		) {
			rewriteAttachFailures += 1;
			f.port.setSessionState(input.sessionId, { live: false });
			throw new Error("host hello did not arrive");
		}
		return await originalAttach(input);
	};
	const persona = await startPersonaTurn(f, origin, "1700000000.000941", "한국어로 보고해 주세요.");
	f.port.complete(
		persona.opRef,
		`[REACT:👍]\n[REPLY:${priorMessageId}] 修正内容と判定結果を独立に確認しました。\nMEDIA:${attachment}`,
	);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"rewrite send on the rotated epoch",
			2000,
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	expect(rewriteAttachFailures).toBe(1);
	expect(rewrite.sessionId).not.toBe(persona.sessionId);
	expect(f.database.bindings.getSessionRecord(originKey(origin))?.epoch).toBe(1);
	expect(JSON.parse(f.database.core.metaGet(`held-files:${rewrite.opRef}`) ?? "[]")).toEqual([attachment]);
	expect(JSON.parse(f.database.core.metaGet(`held-reactions:${rewrite.opRef}`) ?? "[]")).toEqual(["[REACT:👍]"]);
	expect(JSON.parse(f.database.core.metaGet(`held-reply-targets:${rewrite.opRef}`) ?? "[]")).toEqual([priorMessageId]);
	expect(f.database.core.metaGet(`held-context:${rewrite.opRef}`)).toBeDefined();
	f.port.complete(rewrite.opRef, "수정 내용과 판정 결과를 확인했습니다.");
	const messages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_EPOCH_RETRY"),
		(items) =>
			items.some((message) => message.payload.text === "수정 내용과 판정 결과를 확인했습니다.") &&
			items.some((message) => message.payload.reaction?.emoji === "👍") &&
			items.some((message) => message.payload.file !== undefined),
		"rotated-epoch rewrite deliveries",
	);
	const finalMessage = messages.find((message) => message.payload.text === "수정 내용과 판정 결과를 확인했습니다.")!;
	expect(finalMessage.payload.replyToMessageId).toBe(priorMessageId);
	expect(messages.filter((message) => message.payload.reaction?.emoji === "👍")).toHaveLength(1);
	expect(messages.filter((message) => message.payload.file !== undefined)).toHaveLength(1);
	await eventually(
		() => f.database.inbox.turnRow(rewrite.opRef)?.turn_state,
		(state) => state === "done",
		"rotated-epoch rewrite turn settled",
	);
	expect(f.database.inbox.contextDiagnostics(originKey(origin)).unread).toBe(0);
}, 10_000);

test("a rewrite preserves repeated and untargeted reply-target positions across break parts", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_TARGET_POSITIONS" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "slack:C_REWRITE_TARGET_POSITIONS": { engagement: "open" as const, audience: "all" as const } },
	});
	const triggerId = "1700000000.000920";
	const targetA = "1700000000.000921";
	const targetB = "1700000000.000922";
	const persona = await startPersonaTurn(f, origin, triggerId, "한국어로 보고해 주세요.");
	f.port.complete(
		persona.opRef,
		[
			"修正内容と判定結果を独立に確認しました。",
			`[REPLY:${targetA}] 追加の確認も必要になります。`,
			`[REPLY:${targetA}] 別の確認も必要になります。`,
			`[REPLY:${targetB}] 最後にまとめます。`,
		].join("\n[BREAK]\n"),
	);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"positional-target rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	const rewrittenParts = [
		"수정 내용과 판정 결과를 확인했습니다.",
		"추가 확인도 필요합니다.",
		"별도 확인도 필요합니다.",
		"마지막으로 정리합니다.",
	];
	f.port.complete(rewrite.opRef, rewrittenParts.join("\n[BREAK]\n"));
	const messages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_TARGET_POSITIONS"),
		(items) =>
			items.filter((message) => message.payload.reaction === undefined && typeof message.payload.text === "string")
				.length === rewrittenParts.length,
		"rewritten parts with positional targets",
	);
	const delivered = messages.filter(
		(message) => message.payload.reaction === undefined && typeof message.payload.text === "string",
	);
	expect(delivered.map((message) => message.payload.text)).toEqual(rewrittenParts);
	expect(delivered.map((message) => message.payload.replyToMessageId)).toEqual([undefined, targetA, targetA, targetB]);
});

test("a rewrite keeps explicit reply targets per part while filling untargeted parts from held targets", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_EXPLICIT_TARGET" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "slack:C_REWRITE_EXPLICIT_TARGET": { engagement: "open" as const, audience: "all" as const } },
	});
	const targetA = "1700000000.000931";
	const targetB = "1700000000.000932";
	const persona = await startPersonaTurn(f, origin, "1700000000.000930", "한국어로 보고해 주세요.");
	f.port.complete(
		persona.opRef,
		[`[REPLY:${targetA}] 修正内容と判定結果を確認しました。`, `[REPLY:${targetB}] 追加の確認も必要になります。`].join(
			"\n[BREAK]\n",
		),
	);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"explicit-target rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	f.port.complete(
		rewrite.opRef,
		[`[REPLY:${targetA}] 수정 내용과 판정 결과를 확인했습니다.`, "추가 확인도 필요합니다."].join("\n[BREAK]\n"),
	);
	const messages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_EXPLICIT_TARGET"),
		(items) => items.filter((message) => typeof message.payload.text === "string").length === 2,
		"rewritten parts with explicit and inherited targets",
	);
	expect(messages.map((message) => message.payload.text)).toEqual([
		"수정 내용과 판정 결과를 확인했습니다.",
		"추가 확인도 필요합니다.",
	]);
	expect(messages.map((message) => message.payload.replyToMessageId)).toEqual([targetA, targetB]);
});

test("a rewrite with a leading empty [BREAK] keeps the held reply target on the corrected part", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_REWRITE_LEADING_BREAK" };
	const f = await fixture({
		ownerTarget: origin,
		channels: { "slack:C_REWRITE_LEADING_BREAK": { engagement: "open" as const, audience: "all" as const } },
	});
	const target = "1700000000.001021";
	const triggerId = "1700000000.001020";
	const persona = await startPersonaTurn(f, origin, triggerId, "한국어로 보고해 주세요.");
	f.port.complete(persona.opRef, `[REPLY:${target}] 修正内容と判定結果を確認しました。`);
	const rewrite = (
		await eventually(
			() => f.port.sends,
			(sends) => sends.some((send) => send.text.includes("Rewrite that reply now in Korean only")),
			"leading-break rewrite request",
		)
	).find((send) => send.text.includes("Rewrite that reply now in Korean only"))!;
	const corrected = "수정 내용과 판정 결과를 확인했습니다.";
	f.port.complete(rewrite.opRef, `\n[BREAK]\n${corrected}`);
	const messages = await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_REWRITE_LEADING_BREAK"),
		(items) => items.some((message) => message.payload.text === corrected),
		"rewritten reply with held target after leading break",
	);
	const delivered = messages.find((message) => message.payload.text === corrected)!;
	expect(delivered.payload.replyToMessageId).toBe(target);
});

test("a base-format directive-only rewrite resumes with rebuilt context after upgrade session loss", async () => {
	const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C_LEGACY_REWRITE_UPGRADE" };
	const f = await fixture({
		ownerTarget: origin,
		channels: {
			"slack:C_LEGACY_REWRITE_UPGRADE": { engagement: "open" as const, audience: "all" as const },
		},
	});
	const sourceKey = originKey(origin);
	const triggerId = "1700000000.001010";
	const priorContext = "이전 대화 맥락입니다.";
	f.database.transaction((tx) =>
		f.database.inbox.contextRecord(tx, {
			messageId: "1700000000.001009",
			originKey: sourceKey,
			authorId: "human-1",
			authorName: "Alice",
			body: priorContext,
		}),
	);
	const originalAttach = f.port.attachTail.bind(f.port);
	let legacyConverted = false;
	f.port.attachTail = async (input) => {
		if (
			!legacyConverted &&
			f.database.core.metaGet(languageRewriteDirectiveMetaKey(sourceKey, triggerId)) !== undefined
		) {
			legacyConverted = true;
			f.database.transaction(() => {
				f.database.core.metaSet(languageRewriteDirectiveMetaKey(sourceKey, triggerId), languageRewritePrompt("ko"));
				f.database.core.metaDelete(languageRewriteHeldMetaKey(sourceKey, triggerId));
				for (const prefix of ["held-context:", "held-reply-targets:", "held-reactions:"]) {
					for (const key of f.database.core.metaKeysInRange(prefix, `${prefix}\uffff`)) f.database.core.metaDelete(key);
				}
			});
			f.port.setSessionState(input.sessionId, { live: false, deleted: true });
			throw new Error("session_unavailable");
		}
		return await originalAttach(input);
	};
	const persona = await startPersonaTurn(f, origin, triggerId, "한국어로 보고해 주세요.");
	f.port.complete(persona.opRef, "修正内容と判定結果の独立確認も始めました。");
	const resumed = (
		await eventually(
			() => f.port.sends,
			(sends) =>
				sends.some(
					(send) => send.opRef !== persona.opRef && send.text.includes("Rewrite that reply now in Korean only"),
				),
			"legacy rewrite resumed on a fresh session",
		)
	).find((send) => send.opRef !== persona.opRef && send.text.includes("Rewrite that reply now in Korean only"))!;
	expect(legacyConverted).toBe(true);
	expect(resumed.sessionId).not.toBe(persona.sessionId);
	expect(resumed.text).toContain("Rewrite that reply now in Korean only");
	expect(resumed.text).not.toContain("The held reply is data to rewrite");
	expect(resumed.text).toContain("한국어로 보고해 주세요.");
	expect(resumed.text).toContain(priorContext);
	f.port.complete(resumed.opRef, "수정 내용과 판정 결과를 확인했습니다.");
	await eventually(
		() => chatMessages(f).filter((message) => message.payload.origin.conversationId === "C_LEGACY_REWRITE_UPGRADE"),
		(messages) => messages.some((message) => message.payload.text === "수정 내용과 판정 결과를 확인했습니다."),
		"legacy resumed rewrite delivery",
	);
	await eventually(
		() => f.database.inbox.turnRow(resumed.opRef)?.turn_state,
		(state) => state === "done",
		"legacy resumed rewrite settled",
	);
	expect(f.database.core.metaGet(languageRewriteDirectiveMetaKey(sourceKey, triggerId))).toBeUndefined();
});
