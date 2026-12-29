import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayConfig } from "../src/config";
import { PersonaSessionManager, STALLED_TURN_TERMINAL_TIMEOUT_MS } from "../src/orchestrator/persona-session";
import { deterministicTerminalDeliveryId } from "../src/orchestrator/tail-runner";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

/**
 * The live double-reply (2026-09-02 DM 1468535438498336923): a turn's tail was
 * closed by a broker generation fence, status reconcile then completed the
 * batch from a transcript read, and the same answer went out twice under two
 * different delivery ids. The terminal reply is now keyed on the durable
 * inbound trigger, so the second onTerminal for one batch is a ledger no-op.
 */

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

async function startGateway(port: ScriptedSessionPort, personaNow?: () => number) {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-terminal-idem-"));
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
	database = await Store.open(config.dbPath);
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const runtime = await startUnixServer({
		config,
		database,
		sessionPort: port,
		onStop: () => database?.close(),
		...(personaNow ? { personaNow } : {}),
	});
	server = runtime;
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	for (let attempt = 0; attempt < 60 && client.frames.length < 1; attempt++) await Bun.sleep(5);
	return { client, runtime };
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
			messageId: `m-${id}`,
			engagement: { mentioned: true, group: true, authorId: "human-1" },
		},
	});
}

function messages(client: { frames: any[] }): any[] {
	return client.frames.filter(
		(frame: any) => frame.type === "event" && frame.event === "chat.message" && !frame.payload.reaction,
	);
}

/** Text rows in a conversation's ledger; the 👀 steer acknowledgement is a reaction row. */
function textRows(originKey: string) {
	return database!.outbox
		.rows()
		.filter((row) => row.origin_key === originKey && !JSON.parse(row.payload_json).reaction);
}

async function eventually(predicate: () => boolean, message: string, attempts = 400): Promise<void> {
	for (let attempt = 0; attempt < attempts; attempt++) {
		if (predicate()) return;
		await Bun.sleep(5);
	}
	expect(predicate(), message).toBe(true);
}

test("a batch whose tail was fenced and then reconciled from status invokes onTerminal for one batch at most once", async () => {
	// Drives PersonaSessionManager directly: the server wires onTerminal to the
	// ledger, and the ledger id is the trigger, so one onTerminal == one post.
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	directory = await mkdtemp(join(tmpdir(), "gajaeway-terminal-fence-"));
	database = await Store.open(join(directory, "gateway.db"));
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const terminals: Array<{ trigger: string; text: string }> = [];
	const logs: string[] = [];
	const manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "fence",
		repo: join(directory, "workspace"),
		onTurnStart: ({ trigger, turn }) => ({
			text: trigger.body,
			onTerminal: ({ text }) => {
				terminals.push({ trigger: turn.triggerMessageId, text });
			},
		}),
		log: (line) => {
			logs.push(line);
		},
	});
	try {
		expect(
			database!.transaction((tx) =>
				database!.inbox.enqueue(tx, {
					messageId: "m-fence",
					originKey: "discord/channel/chan-1",
					originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "chan-1" }),
					body: "왜 두 번 말해?",
					receivedAt: new Date().toISOString(),
				}),
			),
		).toBe(true);
		await manager.notifyInbound("discord/channel/chan-1");
		await eventually(() => port.sends.length === 1, "turn was not sent");
		const send = port.sends[0]!;
		// The fence closes the tail BEFORE the terminal frame arrives, exactly as
		// broker_generation_fenced did live; status then reports terminal_ok and the
		// actor reconciles from the original operation result instead of the tail.
		await manager.onBrokerGeneration(2);
		port.seedOperation(send.opRef, send.sessionId, "terminal_ok", "한 번만 말할게");
		await manager.reconcile("discord/channel/chan-1");
		await Bun.sleep(1_200);
		await manager.reconcile("discord/channel/chan-1");
		await manager.reconcile("discord/channel/chan-1");
		await eventually(() => terminals.length >= 1, "reconcile never completed the batch");
		await Bun.sleep(50);
		expect(terminals).toEqual([{ trigger: "m-fence", text: "한 번만 말할게" }]);
		expect(database.inbox.turnRows(database.inbox.nonterminalTurns("discord/channel/chan-1")[0]?.opRef ?? "")).toEqual(
			[],
		);
	} finally {
		await manager.stop();
	}
});

test("red-team B2: the answer ships on the tail, the gateway restarts, status reconcile re-delivers it -> one ledger row", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	const { client } = await startGateway(port);
	sendChannelMessage(client, "r1", "재시작 전에 답해");
	await eventually(() => port.sends.length === 1, "turn was not sent");
	const send = port.sends[0]!;
	// Finalized answer arrives as a tail transcript row after a tool call and
	// answers a human message steered into the turn, so it passes the interim
	// gate (#914): it is delivered NOW under the trigger identity.
	port.emitTool(send.sessionId);
	sendChannelMessage(client, "r2", "아직이야?");
	await eventually(() => port.steers.length === 1, "follow-up was not steered");
	port.emitAssistant(send.sessionId, "재시작해도 한 번만", "evt-final-1", send.opRef);
	await eventually(() => messages(client).length === 1, "tail answer was not delivered");
	const before = textRows("discord/channel/chan-1");
	expect(before).toHaveLength(1);
	expect(before[0]!.delivery_id.startsWith("gw-i-")).toBe(true);
	// The gateway dies before the batch completes; the daemon finishes the op.
	const dbPath = join(directory, "gateway.db");
	await server!.stop();
	server = undefined;
	port.seedOperation(send.opRef, send.sessionId, "terminal_ok", "재시작해도 한 번만");
	// A fresh gateway on the same database recovers the accepted batch with no
	// lifecycle memory and reconciles it from status + original operation result.
	database = await Store.open(dbPath);
	port.bind = bind;
	port.resume = resume;
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath,
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "open" } },
	};
	server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database?.close() });
	await eventually(
		() => database!.inbox.nonterminalTurns("discord/channel/chan-1").length === 0,
		"recovered batch never completed",
		2_000,
	);
	const after = textRows("discord/channel/chan-1");
	expect(after.map((row) => row.delivery_id)).toEqual(before.map((row) => row.delivery_id));
}, 20_000);

test("red-team I2/I5: [BREAK] parts own per-part terminal slots; a regenerated DIFFERENT answer for the same trigger posts nothing", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const { client } = await startGateway(port);
	sendChannelMessage(client, "b1", "세 조각으로");
	await eventually(() => port.sends.length === 1, "turn was not sent");
	const send = port.sends[0]!;
	port.complete(send.opRef, "하나\n[BREAK]\n둘\n[BREAK]\n셋");
	await eventually(() => messages(client).length === 3, "three parts were not delivered");
	const rows = () => database!.outbox.rows().filter((row) => row.origin_key === "discord/channel/chan-1");
	expect(rows().map((row) => JSON.parse(row.payload_json).text)).toEqual(["하나", "둘", "셋"]);
	// Each part landed exactly once under its own terminal slot. Which id a
	// part landed under is an implementation detail; the claim is the contract.
	expect(rows()).toHaveLength(3);
	// A second onTerminal for the SAME trigger with DIFFERENT text must post
	// nothing: every part's slot is already owned by a delivered row, so a
	// regenerated answer's claim returns that row and its ledger id is taken.
	// Exercise the real claim with the real op-ref.
	for (let part = 0; part < 3; part++) {
		const regenerated = deterministicTerminalDeliveryId("discord/channel/chan-1", "m-b1", part);
		const owner = database!.transaction((tx) => database!.inbox.claimTerminal(tx, send.opRef, part, regenerated));
		expect(rows().some((row) => row.delivery_id === owner)).toBe(true);
	}
	expect(rows()).toHaveLength(3);
});

test("red-team G2-B3: a message that arrived mid-turn and dispatched later never inherits the previous answer", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	port.omitStartedAt = true;
	port.fetchLastAssistant = async ({ sessionId }) => {
		const last = [...port.transcript(sessionId)].reverse().find((text) => text.length > 0);
		if (last === undefined) throw new Error("no assistant row");
		return { text: last, pages: 1, complete: true };
	};
	directory = await mkdtemp(join(tmpdir(), "gajaeway-terminal-backlog-"));
	database = await Store.open(join(directory, "gateway.db"));
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const terminals: Array<{ trigger: string; text: string }> = [];
	const manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "backlog",
		repo: join(directory, "workspace"),
		onTurnStart: ({ trigger, turn }) => ({
			text: trigger.body,
			onTerminal: ({ text }) => {
				terminals.push({ trigger: turn.triggerMessageId, text });
			},
		}),
		log: () => {},
	});
	const enqueue = (messageId: string, body: string, receivedAt: string) =>
		expect(
			database!.transaction((tx) =>
				database!.inbox.enqueue(tx, {
					messageId,
					originKey: "discord/channel/chan-1",
					originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "chan-1" }),
					body,
					receivedAt,
				}),
			),
		).toBe(true);
	try {
		// Turn 1 is running when message 2 arrives (steer fails, row stays pending).
		enqueue("m-c1", "첫 질문", new Date(Date.now() - 5_000).toISOString());
		await manager.notifyInbound("discord/channel/chan-1");
		await eventually(() => port.sends.length === 1, "first turn was not sent");
		enqueue("m-c2", "밀린 질문", new Date(Date.now() - 4_000).toISOString());
		// Turn 1 completes AFTER message 2's inclusion cutoff (received_at + 0ms).
		await Bun.sleep(50);
		port.complete(port.sends[0]!.opRef, "첫 답");
		await eventually(() => terminals.length === 1, "first reply missing");
		// The backlog batch dispatches now with an old cutoff; its op then ends
		// with NO assistant row of its own.
		await manager.notifyInbound("discord/channel/chan-1");
		await eventually(() => port.sends.length === 2, "backlog turn was not sent");
		const second = port.sends[1]!;
		port.seedOperation(second.opRef, second.sessionId, "terminal_ok", "");
		await manager.reconcile("discord/channel/chan-1");
		await Bun.sleep(400);
		await manager.reconcile("discord/channel/chan-1");
		await eventually(() => terminals.length === 2, "backlog batch never completed");
		expect(terminals).toEqual([
			{ trigger: "m-c1", text: "첫 답" },
			{ trigger: "m-c2", text: "" },
		]);
	} finally {
		await manager.stop();
	}
});

test("red-team I4: id-less interim parts get distinct ids; the same text at the terminal pass collides", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	directory = await mkdtemp(join(tmpdir(), "gajaeway-terminal-interim-"));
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
	database = await Store.open(config.dbPath);
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort: port,
		onStop: () => database?.close(),
	});
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	for (let attempt = 0; attempt < 60 && client.frames.length < 1; attempt++) await Bun.sleep(5);
	sendChannelMessage(client, "i1", "중간 보고 두 개");
	await eventually(() => port.sends.length === 1, "turn was not sent");
	const send = port.sends[0]!;
	port.emitTool(send.sessionId);
	// Mid-work text ships only as the answer to a steered human message (#914).
	sendChannelMessage(client, "i2", "뭐 찾았어?");
	await eventually(() => port.steers.length === 1, "follow-up was not steered");
	// gjc 0.16 synthesizes ids the runner treats as absent; model that with none.
	const answer = "첫 번째 발견: 500이 3분마다 찍힘\n[BREAK]\n두 번째 발견: 토큰 갱신이 실패함";
	port.emitAssistant(send.sessionId, answer, null, send.opRef);
	await eventually(() => messages(client).length === 2, "two interim findings were not delivered");
	expect(new Set(textRows("discord/channel/chan-1").map((row) => row.delivery_id)).size).toBe(2);
	// The same text reaching the terminal pass collides with the text-keyed
	// interim ids: each part's slot points at the row already delivered.
	port.complete(send.opRef, answer);
	await eventually(() => database!.inbox.nonterminalTurns("discord/channel/chan-1").length === 0, "turn never settled");
	expect(textRows("discord/channel/chan-1")).toHaveLength(2);
});

test("a tail-less reconcile never reposts a previous turn's answer as the current turn's reply", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	// A runtime that reports no startedAt used to fall back to an unbounded
	// last-assistant read, which is how the previous turn's text got reposted.
	port.omitStartedAt = true;
	// `session.last_assistant` is session-wide: it returns the newest assistant
	// row regardless of which turn produced it (the live 2026-09-02 shape).
	port.fetchLastAssistant = async ({ sessionId }) => {
		const last = [...port.transcript(sessionId)].reverse().find((text) => text.length > 0);
		if (last === undefined) throw new Error("no assistant row");
		return { text: last, pages: 1, complete: true };
	};
	directory = await mkdtemp(join(tmpdir(), "gajaeway-terminal-repost-"));
	database = await Store.open(join(directory, "gateway.db"));
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const terminals: Array<{ trigger: string; text: string }> = [];
	const manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "repost",
		repo: join(directory, "workspace"),
		onTurnStart: ({ trigger, turn }) => ({
			text: trigger.body,
			onTerminal: ({ text }) => {
				terminals.push({ trigger: turn.triggerMessageId, text });
			},
		}),
		log: () => {},
	});
	const enqueue = (messageId: string, body: string) =>
		expect(
			database!.transaction((tx) =>
				database!.inbox.enqueue(tx, {
					messageId,
					originKey: "discord/channel/chan-1",
					originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "chan-1" }),
					body,
					receivedAt: new Date().toISOString(),
				}),
			),
		).toBe(true);
	try {
		enqueue("m-a1", "첫 질문");
		await manager.notifyInbound("discord/channel/chan-1");
		await eventually(() => port.sends.length === 1, "first turn was not sent");
		port.complete(port.sends[0]!.opRef, "첫 답");
		await eventually(() => terminals.length === 1, "first reply missing");

		enqueue("m-a2", "둘째 질문");
		await manager.notifyInbound("discord/channel/chan-1");
		await eventually(() => port.sends.length === 2, "second turn was not sent");
		const second = port.sends[1]!;
		// The second op completes with NO assistant row of its own (tool-only
		// turn); the tail never shows terminal, so status reconcile completes it.
		port.seedOperation(second.opRef, second.sessionId, "terminal_ok", "");
		await manager.reconcile("discord/channel/chan-1");
		await Bun.sleep(400);
		await manager.reconcile("discord/channel/chan-1");
		await eventually(() => terminals.length === 2, "second batch never completed");
		expect(terminals).toEqual([
			{ trigger: "m-a1", text: "첫 답" },
			{ trigger: "m-a2", text: "" },
		]);
	} finally {
		await manager.stop();
	}
});

test("red-team G3-B1: new input after a recovered failure cannot inherit the failed attempt's row", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	port.omitStartedAt = true;
	port.fetchLastAssistant = async ({ sessionId }) => {
		const last = [...port.transcript(sessionId)].reverse().find((text) => text.length > 0);
		if (last === undefined) throw new Error("no assistant row");
		return { text: last, pages: 1, complete: true };
	};
	directory = await mkdtemp(join(tmpdir(), "gajaeway-terminal-requeue-"));
	database = await Store.open(join(directory, "gateway.db"));
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const terminals: Array<{ trigger: string; text: string }> = [];
	const logs: string[] = [];
	const make = () =>
		new PersonaSessionManager({
			database: database!,
			port,
			instanceId: "requeue",
			repo: join(directory, "workspace"),
			onTurnStart: ({ trigger, turn }) => ({
				text: trigger.body,
				onTerminal: ({ text }) => {
					terminals.push({ trigger: turn.triggerMessageId, text });
				},
			}),
			log: (line) => {
				logs.push(line);
			},
		});
	const manager = make();
	let recovered: PersonaSessionManager | undefined;
	try {
		expect(
			database!.transaction((tx) =>
				database!.inbox.enqueue(tx, {
					messageId: "m-q1",
					originKey: "discord/channel/chan-1",
					originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "chan-1" }),
					body: "재시도",
					receivedAt: new Date().toISOString(),
				}),
			),
		).toBe(true);
		await manager.notifyInbound("discord/channel/chan-1");
		await eventually(() => port.sends.length === 1, "first attempt was not sent");
		const first = port.sends[0]!;
		const firstBatch = database.inbox.nonterminalTurns("discord/channel/chan-1")[0]!;
		const firstFloor = database.inbox.turnDispatchedAt(firstBatch.opRef);
		expect(firstFloor).toBeDefined();
		// The gateway dies mid-turn. The daemon writes an assistant row for the
		// attempt and then the attempt FAILS.
		await manager.stop();
		port.emitAssistant(first.sessionId, "실패한 시도의 잔여 텍스트", null, first.opRef);
		port.seedOperation(first.opRef, first.sessionId, "failed", "");
		await Bun.sleep(20);
		// Recovery settles the failed turn without re-executing its work.
		recovered = make();
		await recovered.recover();
		await Bun.sleep(400);
		await recovered.reconcile("discord/channel/chan-1");
		await eventually(
			() => database!.inbox.nonterminalTurns("discord/channel/chan-1").length === 0,
			"failed turn did not settle",
		);
		expect(port.sends).toHaveLength(1);
		expect(terminals).toEqual([]);
		expect(
			database!.transaction((tx) =>
				database!.inbox.enqueue(tx, {
					messageId: "m-q2",
					originKey: "discord/channel/chan-1",
					originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "chan-1" }),
					body: "new input after failure",
					receivedAt: new Date().toISOString(),
				}),
			),
		).toBe(true);
		await recovered.notifyInbound("discord/channel/chan-1");
		await eventually(() => port.sends.length === 2, "new input was not sent");
		const second = port.sends[1]!;
		expect(second.opRef).not.toBe(first.opRef);
		const secondBatch = database.inbox.nonterminalTurns("discord/channel/chan-1")[0]!;
		const secondFloor = database.inbox.turnDispatchedAt(secondBatch.opRef);
		expect(secondFloor).toBeDefined();
		expect(Date.parse(secondFloor!)).toBeGreaterThan(Date.parse(firstFloor!));
		// New input has its own dispatch floor: the failed attempt's stale row
		// must not become this turn's answer.
		port.seedOperation(second.opRef, second.sessionId, "terminal_ok", "");
		await recovered.reconcile("discord/channel/chan-1");
		await Bun.sleep(400);
		await recovered.reconcile("discord/channel/chan-1");
		await eventually(() => terminals.length >= 1, "new input never completed");
		expect(terminals).toEqual([{ trigger: "m-q2", text: "" }]);
	} finally {
		await recovered?.stop();
		await manager.stop();
	}
});

test("red-team G3-B2: a batch bound before the upgrade, on a runtime without startedAt, is held - never completed empty, never given a prior answer", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	port.omitStartedAt = true;
	directory = await mkdtemp(join(tmpdir(), "gajaeway-terminal-legacy-"));
	database = await Store.open(join(directory, "gateway.db"));
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const terminals: string[] = [];
	const logs: string[] = [];
	const manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "legacy",
		repo: join(directory, "workspace"),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onTerminal: ({ text }) => {
				terminals.push(text);
			},
		}),
		log: (line) => {
			logs.push(line);
		},
	});
	try {
		expect(
			database!.transaction((tx) =>
				database!.inbox.enqueue(tx, {
					messageId: "m-l1",
					originKey: "discord/channel/chan-1",
					originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "chan-1" }),
					body: "업그레이드 전 질문",
					receivedAt: new Date().toISOString(),
				}),
			),
		).toBe(true);
		await manager.notifyInbound("discord/channel/chan-1");
		await eventually(() => port.sends.length === 1, "turn was not sent");
		const send = port.sends[0]!;
		const batch = database.inbox.nonterminalTurns("discord/channel/chan-1")[0]!;
		await manager.stop();
		// Model a row whose dispatch floor was lost (hand-edited / corrupt): no
		// floor was ever recorded.
		const raw = new Database(join(directory, "gateway.db"));
		try {
			raw.exec(`UPDATE inbound_messages SET dispatched_at = NULL WHERE turn_op_ref = '${batch.opRef}'`);
		} finally {
			raw.close();
		}
		// The old daemon finished with a real answer, then the gateway restarted.
		port.seedOperation(send.opRef, send.sessionId, "terminal_ok", "진짜 답");
		const recovered = new PersonaSessionManager({
			database,
			port,
			instanceId: "legacy",
			repo: join(directory, "workspace"),
			onTurnStart: ({ trigger }) => ({
				text: trigger.body,
				onTerminal: ({ text }) => {
					terminals.push(text);
				},
			}),
			log: (line) => {
				logs.push(line);
			},
		});
		try {
			await recovered.recover();
			await Bun.sleep(400);
			await recovered.reconcile("discord/channel/chan-1");
			await Bun.sleep(100);
			expect(terminals).toEqual([]);
			expect(logs.some((line) => line.includes("reason=no_turn_floor"))).toBe(true);
			expect(database.inbox.nonterminalTurns("discord/channel/chan-1")).toHaveLength(1);
		} finally {
			await recovered.stop();
		}
	} finally {
		await manager.stop();
	}
});

test("a foreign turn's answer cannot replace the current turn's result-only terminal reply", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	directory = await mkdtemp(join(tmpdir(), "gajaeway-terminal-offbyone-"));
	database = await Store.open(join(directory, "gateway.db"));
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const terminals: Array<{ trigger: string; text: string }> = [];
	const manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "offbyone",
		repo: join(directory, "workspace"),
		onTurnStart: ({ trigger, turn }) => ({
			text: trigger.body,
			onTerminal: ({ text }) => {
				terminals.push({ trigger: turn.triggerMessageId, text });
			},
		}),
		log: () => {},
	});
	const enqueue = (messageId: string, body: string) =>
		expect(
			database!.transaction((tx) =>
				database!.inbox.enqueue(tx, {
					messageId,
					originKey: "discord/channel/chan-1",
					originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "chan-1" }),
					body,
					receivedAt: new Date().toISOString(),
				}),
			),
		).toBe(true);
	try {
		enqueue("m-o1", "야");
		await manager.notifyInbound("discord/channel/chan-1");
		await eventually(() => port.sends.length === 1, "first turn was not sent");
		const first = port.sends[0]!;
		port.complete(first.opRef, "처리돼서 새 빌드로 올라왔습니다");
		await eventually(() => terminals.length === 1, "first reply missing");

		enqueue("m-o2", "오ㅠ이제 그럼 실전이냐");
		await manager.notifyInbound("discord/channel/chan-1");
		await eventually(() => port.sends.length === 2, "second turn was not sent");
		const second = port.sends[1]!;
		expect(second.sessionId).toBe(first.sessionId);
		// A completed operation on the same session cannot contribute content to this turn.
		port.emitAssistant(second.sessionId, "처리돼서 새 빌드로 올라왔습니다", "foreign-answer", first.opRef);
		// No owned answer frame arrives; the answer is recovered from this operation's turn.result.
		port.completeWithoutAnswerFrame(second.opRef, "네 형님, 여기 있습니다 🦞");
		await eventually(() => terminals.length === 2, "second reply missing");
		expect(terminals).toEqual([
			{ trigger: "m-o1", text: "처리돼서 새 빌드로 올라왔습니다" },
			{ trigger: "m-o2", text: "네 형님, 여기 있습니다 🦞" },
		]);
		expect(port.workerOutputReads.map((read) => read.opRef)).toEqual([second.opRef]);
		await manager.reconcile("discord/channel/chan-1");
		await manager.reconcile("discord/channel/chan-1");
		expect(terminals).toHaveLength(2);
	} finally {
		await manager.stop();
	}
});

test("a stalled turn reconciles terminal status after duplicate mid-work speech and releases queued lane reports", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const { client } = await startGateway(port);
	const db = database;
	if (!db) throw new Error("gateway database was not opened");
	try {
		sendChannelMessage(client, "stall", "start the work");
		await eventually(() => port.sends.length === 1, "initial persona turn was not sent");
		const send = port.sends.at(0);
		if (!send) throw new Error("initial persona send disappeared");

		// Unsteered work narration never reaches chat (#914). Neither update is a
		// terminal frame.
		port.emitAssistant(send.sessionId, "Starting the work now", "work-update-1", send.opRef);
		port.emitAssistant(send.sessionId, "Starting the work now", "work-update-2", send.opRef);
		await Bun.sleep(50);
		expect(messages(client)).toEqual([]);

		// Model the real failure shape: the operation is terminal, but the owner's
		// relay never delivers agent_end. A lane completion report waits in the same
		// origin's durable inbox until status reconciliation closes this turn.
		expect(
			db.transaction((tx) =>
				db.inbox.enqueue(tx, {
					messageId: "lane-completion-report",
					originKey: "discord/channel/chan-1",
					originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "chan-1" }),
					body: "lane complete",
					source: "lane_report",
					receivedAt: new Date().toISOString(),
				}),
			),
		).toBe(true);
		const readsBeforeStall = port.statusReads.length;
		port.emitStall(send.sessionId);
		await eventually(() => port.statusReads.length > readsBeforeStall, "stall did not initiate status reconciliation");
		expect(db.inbox.turnRow(send.opRef)?.turn_state).toBe("accepted");
		const readsAfterStall = port.statusReads.length;
		// Status initially confirms the operation is still running. Once its terminal
		// result appears, the stall-triggered bounded recheck must discover it without
		// another tail frame or the 60-second recovery sweep.
		port.seedOperation(send.opRef, send.sessionId, "terminal_ok", "The work is complete.");

		await eventually(
			() => port.statusReads.length > readsAfterStall && db.inbox.turnRow(send.opRef)?.turn_state === "done",
			"stall status recheck did not reconcile the terminal operation",
		);
		await eventually(
			() => port.sends.length === 2,
			"queued lane report remained blocked after terminal reconciliation",
		);
		expect(messages(client).map((frame) => frame.payload.text)).toEqual(["The work is complete."]);
		const laneSend = port.sends.at(1);
		if (!laneSend) throw new Error("lane report send disappeared");
		expect(laneSend.text).toContain("lane complete");
		port.complete(laneSend.opRef, "lane report received");
		await eventually(() => db.inbox.pendingCount("discord/channel/chan-1") === 0, "lane report did not settle");
	} finally {
		client.close();
	}
});

test("a genuinely in-flight stalled turn sends one cutoff notice and releases the lane report", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const clock = { now: Date.now() };
	const { client } = await startGateway(port, () => clock.now);
	const db = database;
	if (!db) throw new Error("gateway database was not opened");
	try {
		sendChannelMessage(client, "stall-cutoff", "start the lane and report when done");
		await eventually(() => port.sends.length === 1, "persona turn was not sent");
		const send = port.sends.at(0);
		if (!send) throw new Error("persona send disappeared");
		port.emitAssistant(send.sessionId, "The lane is running", "lane-running", send.opRef);
		port.emitAssistant(send.sessionId, "The lane is running", "lane-running-duplicate", send.opRef);
		// Unsteered work narration never reaches chat (#914).
		await Bun.sleep(50);
		expect(messages(client)).toEqual([]);

		expect(
			db.transaction((tx) =>
				db.inbox.enqueue(tx, {
					messageId: "stalled-lane-report",
					originKey: "discord/channel/chan-1",
					originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "chan-1" }),
					body: "lane complete",
					source: "lane_report",
					receivedAt: new Date().toISOString(),
				}),
			),
		).toBe(true);
		port.setActivity(send.sessionId, "tool", clock.now);
		const readsBeforeStall = port.statusReads.length;
		port.emitStall(send.sessionId);
		await eventually(() => port.statusReads.length > readsBeforeStall, "stall did not inspect operation status");
		expect(db.inbox.turnRow(send.opRef)?.turn_state).toBe("accepted");

		clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
		await eventually(() => db.inbox.turnRow(send.opRef)?.turn_state === "done", "stalled turn did not close");
		await eventually(() => port.sends.length === 2, "queued lane report was not dispatched");
		await eventually(() => messages(client).length === 1, "cutoff notice was not delivered");
		const replies = messages(client).map((frame) => frame.payload.text as string);
		expect(replies).toHaveLength(1);
		expect(replies[0]).toContain("[turn failed] This message was not answered.");
		const laneSend = port.sends.at(1);
		if (!laneSend) throw new Error("lane report send disappeared");
		expect(laneSend.text).toContain("lane complete");
		expect(port.closes.map((close) => close.sessionId)).toEqual([send.sessionId]);
		port.complete(laneSend.opRef, "lane report received");
		await eventually(() => db.inbox.pendingCount("discord/channel/chan-1") === 0, "lane report did not settle");
	} finally {
		client.close();
	}
});

test("a stalled turn whose reply ended with stopReason stop delivers that reply, not a failure notice", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const clock = { now: Date.now() };
	const { client } = await startGateway(port, () => clock.now);
	const db = database;
	if (!db) throw new Error("gateway database was not opened");
	try {
		sendChannelMessage(client, "stall-stop-reply", "ask for an answer that will complete properly");
		await eventually(() => port.sends.length === 1, "persona turn was not sent");
		const send = port.sends.at(0);
		if (!send) throw new Error("persona send disappeared");
		// Set up the transcript with a reply that ended with stopReason "stop"
		port.appendAssistant(send.sessionId, "Here is my answer", clock.now, "stop");
		port.emitAssistant(send.sessionId, "Here is my answer", "answer-frame", send.opRef);
		// Unsteered mid-work text stays off chat (#914) until the turn settles.
		await Bun.sleep(50);
		expect(messages(client)).toEqual([]);

		// Simulate stall without emitting agent_end
		port.setActivity(send.sessionId, "tool", clock.now);
		const readsBeforeStall = port.statusReads.length;
		port.emitStall(send.sessionId);
		await eventually(() => port.statusReads.length > readsBeforeStall, "stall did not inspect operation status");
		expect(db.inbox.turnRow(send.opRef)?.turn_state).toBe("accepted");

		// Trigger stall cutoff
		clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
		await eventually(() => db.inbox.turnRow(send.opRef)?.turn_state === "done", "stalled turn did not close");

		// The concluded reply is the answer; no failure notice follows it.
		await eventually(() => messages(client).length === 1, "concluded reply was not delivered at cutoff");
		const replies = messages(client).map((frame) => frame.payload.text as string);
		expect(replies).toHaveLength(1);
		expect(replies[0]).toBe("Here is my answer");
		expect(replies.filter((text) => text.startsWith("[turn failed]"))).toHaveLength(0);

		// Verify session was closed
		expect(port.closes.map((close) => close.sessionId)).toEqual([send.sessionId]);
	} finally {
		client.close();
	}
});

test("a post-start failure under agent_error tells the room the provider's remedy, not a resend", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const { client } = await startGateway(port);
	try {
		sendChannelMessage(client, "expired-sign-in", "summarize the thread");
		await eventually(() => port.sends.length === 1, "persona turn was not sent");
		const send = port.sends.at(0);
		if (!send) throw new Error("persona send disappeared");
		// The live ChatGPT sign-in expiry, as gajae-code reports it.
		port.fail(send.opRef, "Agent run failed after execution started.", {
			code: "agent_error",
			outcome: {
				kind: "failed",
				phase: "post_start",
				category: "agent_runtime",
				provenance: "agent_failed",
				providerCode: "token_expired",
			},
		});
		await eventually(() => messages(client).length === 1, "failure notice was not delivered");
		const notice = messages(client)[0]!.payload.text as string;
		expect(notice).toContain("sign in again on the gateway's source profile");
		expect(notice).toContain(
			"(diagnosis: agent_error [provider: token_expired]: Agent run failed after execution started.)",
		);
		expect(notice).not.toContain("send it again in a moment");
	} finally {
		client.close();
	}
});

for (const reason of ["provider_quota_exhausted", "provider_rate_limited"] as const) {
	test(`usage-limit remedy preserves ${reason} evidence in chat`, async () => {
		const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
		const { client } = await startGateway(port);
		try {
			sendChannelMessage(client, reason, "summarize the thread");
			await eventually(() => port.sends.length === 1, "persona turn was not sent");
			const send = port.sends[0]!;
			port.setFailedTurnEvidence(send.sessionId, reason, reason === "provider_rate_limited" ? 60000 : undefined);
			port.fail(send.opRef, "Agent run failed.", {
				code: "agent_error",
				outcome: {
					kind: "failed",
					phase: "post_start",
					category: "agent_runtime",
					provenance: "agent_failed",
					providerCode: "usage_limit_reached",
				},
			});
			await eventually(() => messages(client).length === 1, "failure notice was not delivered");
			const notice = messages(client)[0]!.payload.text as string;
			expect(notice).toContain("Wait until the limit resets");
			expect(notice).toContain("switch the model or account");
			expect(notice).toContain(`(diagnosis: ${reason} [provider: usage_limit_reached]:`);
			if (reason === "provider_rate_limited") expect(notice).toMatch(/retry after \d{4}-\d\d-\d\dT/);
			else expect(notice).toContain("HTTP 402");
		} finally {
			client.close();
		}
	});
}

test("expected mid-work speech suppression is logged at info, not error", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` });
	const originalError = console.error;
	const originalInfo = console.info;
	const errors: string[] = [];
	const infos: string[] = [];
	console.error = (...args: unknown[]) => void errors.push(args.map(String).join(" "));
	console.info = (...args: unknown[]) => void infos.push(args.map(String).join(" "));
	let client: { send(value: unknown): void; close(): void } | undefined;
	try {
		const started = await startGateway(port);
		client = started.client;
		sendChannelMessage(client, "speech-log", "start the work");
		await eventually(() => port.sends.length === 1, "persona turn was not sent");
		const send = port.sends[0]!;
		port.emitAssistant(send.sessionId, "Starting the work now", "work-update-log", send.opRef);
		await eventually(
			() => infos.some((line) => line.startsWith("gateway mid-work speech suppressed ")),
			"mid-work speech suppression was not logged at info",
		);
		expect(errors.some((line) => line.startsWith("gateway mid-work speech suppressed "))).toBe(false);
		port.complete(send.opRef, "work finished");
		await eventually(
			() => database!.inbox.turnRow(send.opRef)?.turn_state === "done",
			"turn did not settle after the suppressed narration",
		);
	} finally {
		client?.close();
		console.error = originalError;
		console.info = originalInfo;
	}
});
