import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayConfig } from "../src/config";
import { type BotAudienceLimits, BotAudienceTurnGuard } from "../src/engagement/policy";
import { PersonaSessionManager, TERMINAL_TEXT_PENDING } from "../src/orchestrator/persona-session";
import { deterministicTerminalDeliveryId } from "../src/orchestrator/tail-runner";
import { deterministicBindHoldDeliveryId, type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

const ORIGIN = "discord/channel/bot-budget";
const ORIGIN_REF = { platform: "discord", kind: "channel", conversationId: "bot-budget" };
/** These cases are about the one-turn budget, so they configure it explicitly; the default is unlimited. */
const CAP_ONE: BotAudienceLimits = { maxConsecutiveTurns: 1, maxTurnsPerWindow: 30 };

let directory = "";
let database: Store | undefined;
let manager: PersonaSessionManager | undefined;
let server: GatewayServer | undefined;

type TestFrame = {
	readonly id?: string;
	readonly result?: {
		readonly engaged?: boolean;
		readonly engagement?: { readonly botAudienceDeclines: number; readonly botAudienceRateLimited: number };
	};
};

async function eventually(predicate: () => boolean, message: string, attempts = 400): Promise<void> {
	for (let attempt = 0; attempt < attempts; attempt++) {
		if (predicate()) return;
		await Bun.sleep(5);
	}
	expect(predicate(), message).toBe(true);
}

afterEach(async () => {
	await manager?.stop();
	manager = undefined;
	await server?.stop();
	server = undefined;
	database?.close();
	database = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

async function connect(
	socketPath: string,
): Promise<{ send(value: unknown): void; frames: TestFrame[]; close(): void }> {
	const frames: TestFrame[] = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			data(_socket, data) {
				buffered += Buffer.from(data).toString();
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) if (line) frames.push(JSON.parse(line) as TestFrame);
			},
		},
	});
	return { send: (value) => socket.write(`${JSON.stringify(value)}\n`), frames, close: () => socket.end() };
}

async function waitForFrame(frames: TestFrame[], id: string): Promise<TestFrame> {
	for (let attempt = 0; attempt < 400; attempt++) {
		const frame = frames.find((candidate) => candidate.id === id);
		if (frame) return frame;
		await Bun.sleep(5);
	}
	throw new Error(`frame ${id} did not arrive`);
}

function resultOf(frame: TestFrame): NonNullable<TestFrame["result"]> {
	if (!frame.result) throw new Error("response frame has no result");
	return frame.result;
}

async function startBotTurn(claimTerminal: boolean) {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-bot-audience-refund-"));
	database = await Store.open(join(directory, "gateway.db"));
	const port = attachTestBrokerOwnership(
		database,
		new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` }),
		join(directory, "agent"),
	);
	const guard = new BotAudienceTurnGuard(database.core);
	const messageId = "bot-trigger";
	expect(
		database!.transaction((tx) =>
			database!.inbox.enqueue(tx, {
				messageId,
				originKey: ORIGIN,
				originRefJson: JSON.stringify(ORIGIN_REF),
				body: "scheduled bot request",
				engagementJson: JSON.stringify({ mentioned: true, group: true, authorId: "bot", authorIsBot: true }),
			}),
		),
	).toBe(true);
	guard.recordBotAdmission(ORIGIN, messageId);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "bot-audience-test",
		repo: join(directory, "workspace"),
		onTurnStart: ({ turn }) => ({
			text: "bot turn",
			onTerminal: () => {
				if (claimTerminal)
					database?.transaction((tx) => database?.inbox.claimTerminal(tx, turn.opRef, 0, "answer-delivery"));
			},
			onFailure: () => {},
			onSettled: ({ terminalDeliveryId }) => {
				if (terminalDeliveryId === null) guard.releaseUnansweredAdmission(ORIGIN, messageId);
			},
		}),
	});
	await manager.notifyInbound(ORIGIN);
	await eventually(() => port.sends.length === 1, "bot trigger was not sent");
	const firstSend = port.sends[0];
	if (!firstSend) throw new Error("bot trigger send disappeared");
	return { guard, port, opRef: firstSend.opRef };
}

/**
 * A scripted port whose first prompt is parked until the test releases it.
 * `chat.send` replies before the turn is dispatched, and a first engaged turn
 * awaits the memory refresh before bootstrap (#893), so on a slow runner its
 * prompt lands after the test has read every response. Parking the first send
 * makes that ordering deterministic on every platform.
 */
function dispatchGatedPort(): { port: ScriptedSessionPort; releaseDispatch(): void } {
	if (!database) throw new Error("dispatch-gated port needs an open database");
	let release!: () => void;
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	let parked = false;
	const port = attachTestBrokerOwnership(
		database,
		new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey}-${input.epoch}` }),
		join(directory, "agent"),
	);
	const send = port.send.bind(port);
	port.send = async (input) => {
		if (!parked) {
			parked = true;
			await gate;
		}
		return send(input);
	};
	return { port, releaseDispatch: () => release() };
}

/**
 * Terminates every dispatched turn, including one that lands after the asserts,
 * and waits until no turn for this origin is in flight. Failing a snapshot of
 * `port.sends` instead leaves the late prompt unanswered, so afterEach waits on
 * it past the hook timeout.
 */
async function finishDispatchedTurns(port: ScriptedSessionPort): Promise<void> {
	if (!database) throw new Error("settling dispatched turns needs an open database");
	const store = database;
	const terminated = new Set<string>();
	await eventually(() => {
		for (const send of port.sends) {
			if (terminated.has(send.opRef)) continue;
			terminated.add(send.opRef);
			port.fail(send.opRef, "fixture turn finished");
		}
		return (
			port.sends.length > 0 &&
			store.inbox.nonterminalTurns(ORIGIN).length === 0 &&
			port.sends.every((send) => store.inbox.turnRow(send.opRef)?.turn_state === "done")
		);
	}, "dispatched turns did not settle");
}

test("an unanswered bot turn refunds its admission and the next bot follow-up is admitted", async () => {
	const { guard, port, opRef } = await startBotTurn(false);
	port.fail(opRef, "prompt deadline exceeded");
	await eventually(() => database?.inbox.turnRow(opRef)?.turn_state === "done", "failed bot turn did not settle");
	expect(guard.canAdmit(ORIGIN, CAP_ONE).admit).toBe(true);
	guard.recordBotAdmission(ORIGIN, "bot-follow-up");
	expect(guard.canAdmit(ORIGIN, CAP_ONE).admit).toBe(false);
});

test("a bot turn that claims its terminal slot stays spent until a human message", async () => {
	const { guard, port, opRef } = await startBotTurn(true);
	port.complete(opRef, "answered");
	await eventually(() => database?.inbox.turnRow(opRef)?.turn_state === "done", "answered bot turn did not settle");
	expect(guard.canAdmit(ORIGIN, CAP_ONE).admit).toBe(false);
	guard.recordHumanMessage(ORIGIN);
	expect(guard.canAdmit(ORIGIN, CAP_ONE).admit).toBe(true);
});

test.each([
	"answer",
	"deadline",
])("a bot admission stays charged through pending answer settlement: %s", async (outcome) => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-bot-audience-pending-"));
	const workspace = join(directory, "workspace");
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "discord:bot-budget": { engagement: "open", audience: "all", botAudienceMaxConsecutiveTurns: 1 } },
	};
	database = await Store.open(config.dbPath);
	const store = database;
	const guard = new BotAudienceTurnGuard(store.core);
	const port = new ScriptedSessionPort({ onBind: (input) => `session-${input.epoch}` });
	let outputPending = true;
	const fetchWorkerOutput = port.fetchWorkerOutput.bind(port);
	port.fetchWorkerOutput = async (input) =>
		outputPending ? { status: "absent", code: "output_pending" } : fetchWorkerOutput(input);
	const fetchAssistantSince = port.fetchAssistantSince.bind(port);
	port.fetchAssistantSince = async (input) => (outputPending ? undefined : await fetchAssistantSince(input));
	const messageId = "bot-pending-trigger";
	const opRef = "gw-p-bot-pending";
	const answer = "late bot answer";
	const bound = await port.bind({ originKey: ORIGIN, epoch: 0, repo: workspace });
	const dispatchedAt = new Date(Date.now() - 60_000).toISOString();
	store.transaction((tx) => {
		store.bindings.bindAtEpoch(tx, ORIGIN, bound.sessionId, 0);
		store.inbox.enqueue(tx, {
			messageId,
			originKey: ORIGIN,
			originRefJson: JSON.stringify(ORIGIN_REF),
			body: "scheduled bot request",
			engagementJson: JSON.stringify({ mentioned: true, group: true, authorId: "bot", authorIsBot: true }),
			receivedAt: dispatchedAt,
		});
		store.inbox.bindTurn(tx, {
			messageId,
			originKey: ORIGIN,
			epoch: 0,
			opRef,
			sessionId: bound.sessionId,
			dispatchedAt,
		});
		store.inbox.markSendAttempted(tx, opRef, [messageId], dispatchedAt);
		store.inbox.turnAccept(tx, opRef);
	});
	guard.recordBotAdmission(ORIGIN, messageId);
	port.seedAcceptedSend({ sessionId: bound.sessionId, repo: workspace, text: "scheduled bot request", opRef });
	port.complete(opRef, answer);
	let offsetMs = 0;
	const start = async () => {
		server = await startUnixServer({
			config,
			database: store,
			sessionPort: port,
			workspace,
			personaNow: () => Date.now() + offsetMs,
		});
	};
	const expectCharged = () => {
		expect(guard.consecutiveTurns(ORIGIN)).toBe(1);
		expect(guard.windowedTurns(ORIGIN)).toBe(1);
		expect(guard.canAdmit(ORIGIN, CAP_ONE).admit).toBe(false);
	};
	await start();
	await eventually(
		() => store.core.metaGet(`terminal_text_miss:${opRef}`) !== undefined,
		"first output miss was not recorded",
		3000,
	);
	expectCharged();
	offsetMs = 2 * 60_000;
	await eventually(() => store.inbox.turnRow(opRef)?.turn_state === "done", "pending bot turn did not settle", 3000);
	// Stop waits for settlement callbacks, so this checks the production refund path,
	// not just the earlier transaction that marks the trigger done.
	await server?.stop("pending settlement");
	server = undefined;
	const lateKey = `terminal-text-late:${ORIGIN}#${opRef}`;
	expect(store.core.metaGet(lateKey)).toBeDefined();
	const noticeId = deterministicBindHoldDeliveryId(ORIGIN, messageId, TERMINAL_TEXT_PENDING);
	expect(store.outbox.get(noticeId)).toBeDefined();
	expectCharged();
	outputPending = outcome === "deadline";
	offsetMs += (outputPending ? 31 : 2) * 60_000;
	await start();
	const answerId = deterministicTerminalDeliveryId(ORIGIN, messageId, 0);
	await eventually(() => store.core.metaGet(lateKey) === undefined, "late bot answer watch was not cleared", 3000);
	if (outputPending) {
		expect(store.outbox.get(answerId)).toBeUndefined();
		expect(guard.consecutiveTurns(ORIGIN)).toBe(0);
		expect(guard.windowedTurns(ORIGIN)).toBe(0);
		return;
	}
	const delivery = store.outbox.get(answerId);
	expect(delivery && JSON.parse(delivery.payloadJson)).toMatchObject({ text: answer });
	expectCharged();
	guard.recordHumanMessage(ORIGIN);
	expect(guard.consecutiveTurns(ORIGIN)).toBe(0);
	expect(guard.windowedTurns(ORIGIN)).toBe(1);
	expect(guard.canAdmit(ORIGIN, CAP_ONE).admit).toBe(true);
}, 60_000);

test("a late refund does not remove a newer bot turn from the rate window", () => {
	const guard = new BotAudienceTurnGuard();
	guard.recordBotAdmission(ORIGIN, "pending", 0);
	guard.recordBotAdmission(ORIGIN, "answered", 90_000);
	guard.releaseUnansweredAdmission(ORIGIN, "pending");
	expect(guard.consecutiveTurns(ORIGIN)).toBe(1);
	expect(guard.windowedTurns(ORIGIN, 90_000)).toBe(1);
});

test("a late refund still decrements its admission after more than 64 newer admissions", () => {
	const guard = new BotAudienceTurnGuard();
	const base = 1_000_000;
	guard.recordBotAdmission(ORIGIN, "watched", base);
	for (let turn = 0; turn < 64; turn++) guard.recordBotAdmission(ORIGIN, `newer-${turn}`, base + turn + 1);
	const limits: BotAudienceLimits = { maxConsecutiveTurns: 65, maxTurnsPerWindow: 65 };
	expect(guard.consecutiveTurns(ORIGIN)).toBe(65);
	expect(guard.canAdmit(ORIGIN, limits, base + 65)).toEqual({ admit: false, reason: "budget_spent" });

	guard.releaseUnansweredAdmission(ORIGIN, "watched");
	expect(guard.consecutiveTurns(ORIGIN)).toBe(64);
	expect(guard.windowedTurns(ORIGIN, base + 65)).toBe(64);
	expect(guard.canAdmit(ORIGIN, limits, base + 65).admit).toBe(true);

	// A replayed refund of the evicted admission must not decrement another turn.
	guard.releaseUnansweredAdmission(ORIGIN, "watched");
	expect(guard.consecutiveTurns(ORIGIN)).toBe(64);
});

test("an answered admission evicted from the rolling history is no longer refundable", () => {
	const guard = new BotAudienceTurnGuard();
	const base = 1_000_000;
	guard.recordBotAdmission(ORIGIN, "answered", base);
	guard.acknowledgeBotAdmission(ORIGIN, "answered");
	for (let turn = 0; turn < 64; turn++) guard.recordBotAdmission(ORIGIN, `newer-${turn}`, base + turn + 1);
	guard.releaseUnansweredAdmission(ORIGIN, "answered");
	expect(guard.consecutiveTurns(ORIGIN)).toBe(65);
});

test("replaying settlement refunds at most once and never below zero", async () => {
	const { guard, port, opRef } = await startBotTurn(false);
	port.fail(opRef, "prompt deadline exceeded");
	await eventually(() => database?.inbox.turnRow(opRef)?.turn_state === "done", "failed bot turn did not settle");
	guard.releaseUnansweredAdmission(ORIGIN, "bot-trigger");
	expect(guard.canAdmit(ORIGIN, CAP_ONE).admit).toBe(true);
	guard.recordBotAdmission(ORIGIN, "new-bot-trigger");
	guard.releaseUnansweredAdmission(ORIGIN, "bot-trigger");
	expect(guard.canAdmit(ORIGIN, CAP_ONE).admit).toBe(false);
	guard.releaseUnansweredAdmission(ORIGIN, "new-bot-trigger");
	expect(guard.canAdmit(ORIGIN, CAP_ONE).admit).toBe(true);
});

test("guard state survives restart; a human message clears the budget and keeps the rate window", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-bot-audience-state-"));
	const dbPath = join(directory, "gateway.db");
	database = await Store.open(dbPath);
	const first = new BotAudienceTurnGuard(database.core);
	first.recordBotAdmission(ORIGIN, "bot-trigger");
	database.close();
	database = await Store.open(dbPath);
	const restarted = new BotAudienceTurnGuard(database.core);
	expect(restarted.canAdmit(ORIGIN, CAP_ONE).admit).toBe(false);
	restarted.recordHumanMessage(ORIGIN);
	// The consecutive budget is spent by conversation flow and reset by a human.
	// The runaway window is not, so the row survives until the window itself ages out.
	expect(restarted.consecutiveTurns(ORIGIN)).toBe(0);
	expect(restarted.windowedTurns(ORIGIN)).toBe(1);
	database.close();
	database = await Store.open(dbPath);
	const reopened = new BotAudienceTurnGuard(database.core);
	expect(reopened.canAdmit(ORIGIN, CAP_ONE).admit).toBe(true);
	reopened.recordHumanMessage(ORIGIN, Date.now() + 2 * 60_000);
	expect(database.core.metaGet(`bot-audience-state:${ORIGIN}`)).toBeUndefined();
});

test("only addressed bot declines increment the durable operator counter", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-bot-audience-declines-"));
	database = await Store.open(join(directory, "gateway.db"));
	const guard = new BotAudienceTurnGuard(database.core);
	guard.recordBotAudienceDecline(true);
	guard.recordBotAudienceDecline(false);
	expect(guard.botAudienceDeclines()).toBe(1);
	expect(new BotAudienceTurnGuard(database.core).botAudienceDeclines()).toBe(1);
});

test("the gateway counts addressed declines, ignores unaddressed bot chatter, and projects the counter", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-bot-audience-status-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "discord:bot-budget": { engagement: "open", audience: "all", botAudienceMaxConsecutiveTurns: 1 } },
	};
	database = await Store.open(config.dbPath);
	const { port, releaseDispatch } = dispatchGatedPort();
	server = await startUnixServer({ config, database, sessionPort: port });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	for (let attempt = 0; attempt < 400 && client.frames.length < 1; attempt++) await Bun.sleep(5);
	client.send({
		v: "0.1",
		type: "request",
		id: "admit",
		verb: "chat.send",
		params: {
			origin: ORIGIN_REF,
			text: "first bot request",
			messageId: "bot-status-1",
			engagement: { mentioned: true, group: true, authorId: "bot", authorIsBot: true },
		},
	});
	expect(resultOf(await waitForFrame(client.frames, "admit")).engaged).toBe(true);
	client.send({
		v: "0.1",
		type: "request",
		id: "addressed-decline",
		verb: "chat.send",
		params: {
			origin: ORIGIN_REF,
			text: "addressed follow-up",
			messageId: "bot-status-2",
			engagement: { mentioned: true, group: true, authorId: "bot", authorIsBot: true },
		},
	});
	expect(resultOf(await waitForFrame(client.frames, "addressed-decline")).engaged).toBe(false);
	client.send({
		v: "0.1",
		type: "request",
		id: "unaddressed-decline",
		verb: "chat.send",
		params: {
			origin: ORIGIN_REF,
			text: "unaddressed chatter",
			messageId: "bot-status-3",
			engagement: { mentioned: false, group: true, authorId: "bot", authorIsBot: true },
		},
	});
	expect(resultOf(await waitForFrame(client.frames, "unaddressed-decline")).engaged).toBe(false);
	client.send({ v: "0.1", type: "request", id: "status", verb: "gateway.status" });
	expect(resultOf(await waitForFrame(client.frames, "status")).engagement).toEqual({
		botAudienceDeclines: 1,
		botAudienceRateLimited: 0,
	});
	releaseDispatch();
	await finishDispatchedTurns(port);
	client.close();
});

test("an open bot audience runs consecutive bot turns by default and stops only at the rate limit", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-bot-audience-unlimited-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// No consecutive cap: the channel is open to bots, and only the runaway
		// rate limit — set low here — bounds the conversation.
		channels: { "discord:bot-budget": { engagement: "open", audience: "all", botAudienceMaxTurnsPerWindow: 2 } },
	};
	database = await Store.open(config.dbPath);
	const { port, releaseDispatch } = dispatchGatedPort();
	server = await startUnixServer({ config, database, sessionPort: port });
	const client = await connect(config.socketPath);
	client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	for (let attempt = 0; attempt < 400 && client.frames.length < 1; attempt++) await Bun.sleep(5);
	const botSend = (id: string, messageId: string) =>
		client.send({
			v: "0.1",
			type: "request",
			id,
			verb: "chat.send",
			params: {
				origin: ORIGIN_REF,
				text: `bot message ${messageId}`,
				messageId,
				engagement: { mentioned: true, group: true, authorId: "bot", authorIsBot: true },
			},
		});
	botSend("bot-1", "bot-loop-1");
	expect(resultOf(await waitForFrame(client.frames, "bot-1")).engaged).toBe(true);
	// Two consecutive bot turns with no human in between: impossible before #252.
	botSend("bot-2", "bot-loop-2");
	expect(resultOf(await waitForFrame(client.frames, "bot-2")).engaged).toBe(true);
	botSend("bot-3", "bot-loop-3");
	expect(resultOf(await waitForFrame(client.frames, "bot-3")).engaged).toBe(false);
	client.send({ v: "0.1", type: "request", id: "status", verb: "gateway.status" });
	expect(resultOf(await waitForFrame(client.frames, "status")).engagement).toEqual({
		botAudienceDeclines: 1,
		botAudienceRateLimited: 1,
	});
	releaseDispatch();
	await finishDispatchedTurns(port);
	client.close();
});
