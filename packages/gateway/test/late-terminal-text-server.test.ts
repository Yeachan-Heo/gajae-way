import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayConfig } from "../src/config";
import { TERMINAL_TEXT_PENDING, TERMINAL_TEXT_UNRECOVERABLE_NOTICE } from "../src/orchestrator/persona-session";
import { deterministicTerminalDeliveryId } from "../src/orchestrator/tail-runner";
import { EN_CATALOG, KO_CATALOG } from "../src/server/localization";
import { deterministicBindHoldDeliveryId, type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

const MINUTE = 60_000;
let home = "";
let server: GatewayServer | undefined;

afterEach(async () => {
	await server?.stop("test cleanup");
	server = undefined;
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
}, 30_000);

/** The op finished, but its original output stays unreadable while it is pending. */
class PendingOutputPort extends ScriptedSessionPort {
	readonly pending = new Set<string>();
	readonly outputAttempts: string[] = [];

	override async fetchWorkerOutput(input: Parameters<ScriptedSessionPort["fetchWorkerOutput"]>[0]) {
		this.outputAttempts.push(input.opRef);
		if (this.pending.has(input.opRef)) return { status: "absent", code: "output_pending" } as const;
		return await super.fetchWorkerOutput(input);
	}

	override async fetchAssistantSince(input: Parameters<ScriptedSessionPort["fetchAssistantSince"]>[0]) {
		// A pending result is not readable in the transcript either; otherwise the fake
		// would synthesize the op's text and bypass the pending-output scenario.
		if (this.pending.size > 0) return undefined;
		return await super.fetchAssistantSince(input);
	}
}

async function until(check: () => boolean, message: string, timeoutMs = 15_000): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (!check() && Date.now() < deadline) await Bun.sleep(10);
	expect(check(), message).toBe(true);
}

test.each([
	"empty",
	"notice",
	"completed",
	"completed expiry answer",
	"completed expiry pending notice",
	"completed expiry miss",
	"completed pending notice",
	"completed inflight notice",
	"pruned",
	"old",
	"matching answer",
	"expired matching answer",
	"queued then expired matching answer",
	"confirmed matching answer",
	"korean notice",
	"internal notice",
	"completed korean notice",
	"completed internal notice",
	"completed korean internal notice",
])("a Slack late answer reaches its thread once across restarts (legacy slot: %s)", async (slot) => {
	const legacyNotice = slot !== "empty";
	const queued = slot === "queued then expired matching answer";
	const unsettled = slot.endsWith("pending notice") || slot === "completed inflight notice";
	const expiry = slot.startsWith("completed expiry ");
	const completed =
		slot.startsWith("completed") ||
		queued ||
		slot === "expired matching answer" ||
		slot === "confirmed matching answer";
	const answer = slot.endsWith("matching answer") ? TERMINAL_TEXT_UNRECOVERABLE_NOTICE : "LATE-ANSWER";
	const legacyText = slot.includes("korean internal")
		? KO_CATALOG["turn.completed.internal_text_unrecoverable"]
		: slot.includes("korean")
			? KO_CATALOG["turn.completed.text_unrecoverable"]
			: slot.includes("internal")
				? EN_CATALOG["turn.completed.internal_text_unrecoverable"]
				: EN_CATALOG["turn.completed.text_unrecoverable"];
	home = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-late-terminal-")));
	const workspace = join(home, "workspace");
	await mkdir(workspace, { recursive: true });
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const origin = { platform: "slack", kind: "channel", conversationId: "C1" } as const;
	const originKey = "slack/channel/C1";
	const triggerId = "C1:1796642202.765719";
	const opRef = "gw-p-late-terminal";
	const port = new PendingOutputPort({ onBind: (input) => `session-${input.epoch}` });
	let offsetMs = 0;
	const personaNow = () => Date.now() + offsetMs;

	let db = await Store.open(config.dbPath);
	const bound = await port.bind({ originKey, epoch: 0, repo: workspace });
	expect(db.transaction((tx) => db.bindings.bindAtEpoch(tx, originKey, bound.sessionId, 0))).toBe(true);
	const sentAt = new Date(Date.now() - MINUTE).toISOString();
	db.transaction((tx) => {
		db.inbox.contextRecord(tx, {
			messageId: triggerId,
			originKey,
			authorId: "U1",
			body: "question",
			receivedAt: sentAt,
		});
		db.inbox.enqueue(tx, {
			messageId: triggerId,
			originKey,
			originRefJson: JSON.stringify(origin),
			body: "question",
			engagementJson: JSON.stringify({ mentioned: true, group: true, authorId: "U1" }),
			receivedAt: sentAt,
		});
		db.inbox.bindTurn(tx, {
			messageId: triggerId,
			originKey,
			epoch: 0,
			opRef,
			sessionId: bound.sessionId,
			dispatchedAt: sentAt,
		});
		db.inbox.markSendAttempted(tx, opRef, [triggerId], sentAt);
		db.inbox.turnAccept(tx, opRef);
	});
	port.seedAcceptedSend({ sessionId: bound.sessionId, repo: workspace, text: "question", opRef });
	port.complete(opRef, answer);
	port.pending.add(opRef);
	const legacyId = deterministicTerminalDeliveryId(originKey, triggerId, 0);
	const legacyPayload = JSON.stringify({
		text: legacyText,
		replyToMessageId: triggerId,
	});
	if (legacyNotice) {
		db.transaction((tx) => {
			db.inbox.claimTerminal(tx, opRef, 0, legacyId);
			db.outbox.enqueue(tx, {
				deliveryId: legacyId,
				turnId: "legacy-turn",
				originKey,
				payloadJson: legacyPayload,
			});
			if (slot === "expired matching answer") {
				for (let i = 0; i < 5; i++) db.outbox.fail(tx, legacyId);
			} else if (slot === "completed inflight notice") db.outbox.markInflight(tx, legacyId);
			else if (!queued && !unsettled) db.outbox.confirm(tx, legacyId);
			if (completed || slot === "old") db.inbox.turnComplete(tx, opRef);
		});
		if (slot === "notice") {
			db.transaction((tx) => db.outbox.prune(tx, 7 * 86400000, Date.now() + 8 * 86400000));
			expect(db.outbox.get(legacyId)?.state).toBe("confirmed");
		}
		if (slot === "pruned") {
			// A base-version sweep already removed the confirmed payload.
			const raw = new Database(config.dbPath);
			raw.query("DELETE FROM deliveries WHERE delivery_id = ?").run(legacyId);
			raw.close();
		}
	}

	const start = async (database: Store) => {
		server = await startUnixServer({
			config,
			database,
			sessionPort: port,
			workspace,
			personaNow,
			onStop: () => database.close(),
		});
	};
	const restart = async () => {
		await server?.stop("restart");
		server = undefined;
		db = await Store.open(config.dbPath);
		await start(db);
	};
	const rows = () =>
		db.outbox
			.list({})
			.filter((row) => row.originKey === originKey)
			.map((row) => ({ deliveryId: row.deliveryId, payload: JSON.parse(row.payloadJson) }));
	const lateKey = `terminal-text-late:${originKey}#${opRef}`;

	// Recovery finds the op terminal with its output pending and holds it inside the window.
	if (slot === "old") offsetMs = 31 * MINUTE;
	await start(db);
	if (slot === "old") {
		expect(db.core.metaGet(lateKey)).toBeUndefined();
		return;
	}
	if (completed) {
		await until(() => db.core.metaGet(lateKey) !== undefined, "completed base trigger was skipped", 3000);
		expect(rows()).toHaveLength(1);
		if (unsettled) {
			expect(db.outbox.get(legacyId)?.state).toBe(slot === "completed inflight notice" ? "inflight" : "pending");
		}
		if (slot !== "completed expiry miss") port.pending.delete(opRef);
		const before = db.core.metaGet(lateKey);
		const outputAttemptsBefore = port.outputAttempts.length;
		offsetMs += (expiry ? 31 : 3) * MINUTE;
		await restart();
		if (queued) {
			// A proven match must not duplicate a retryable notice or retire its watch.
			await until(() => db.core.metaGet(lateKey) !== before, "matching answer was not probed");
			expect(db.core.metaGet(lateKey)).toBeDefined();
			expect(rows()).toHaveLength(1);
			db.transaction((tx) => {
				for (let i = 0; i < 5; i++) db.outbox.fail(tx, legacyId);
			});
			offsetMs += 9 * MINUTE;
			await restart();
		}
		await until(() => db.core.metaGet(lateKey) === undefined, "adopted watch was not cleared");
		if (expiry) expect(port.outputAttempts.length).toBeGreaterThan(outputAttemptsBefore);
		expect(db.outbox.get(legacyId)?.state).toBe(
			queued || unsettled || slot === "expired matching answer" ? "expired" : "confirmed",
		);
		expect(db.outbox.get(legacyId)?.payloadJson).toBe(legacyPayload);
		if (slot === "completed expiry miss") {
			expect(rows()).toEqual([{ deliveryId: legacyId, payload: JSON.parse(legacyPayload) }]);
			await restart();
			expect(db.core.metaGet(lateKey)).toBeUndefined();
			expect(rows()).toEqual([{ deliveryId: legacyId, payload: JSON.parse(legacyPayload) }]);
			return;
		}
		if (slot === "confirmed matching answer") {
			expect(rows()).toHaveLength(1);
			return;
		}
		expect(rows()).toContainEqual({
			deliveryId: deterministicTerminalDeliveryId(originKey, triggerId, 1),
			payload: expect.objectContaining({ text: answer, replyToMessageId: triggerId }),
		});
		if (unsettled || expiry) {
			const answerId = deterministicTerminalDeliveryId(originKey, triggerId, 1);
			expect(rows()).toHaveLength(2);
			await restart();
			expect(db.core.metaGet(lateKey)).toBeUndefined();
			expect(rows()).toHaveLength(2);
			expect(db.outbox.listUndelivered(24 * 60 * MINUTE, Date.now(), true).map((row) => row.deliveryId)).toEqual([
				answerId,
			]);
			expect(db.outbox.get(legacyId)?.payloadJson).toBe(legacyPayload);
			if (unsettled) expect(db.outbox.get(legacyId)?.state).toBe("expired");
			expect(port.sendAttempts.filter((send) => send.opRef === opRef)).toHaveLength(1);
		}
		return;
	}
	await until(() => db.core.metaGet(`terminal_text_miss:${opRef}`) !== undefined, "first miss was not recorded");
	expect(db.inbox.turnRow(opRef)?.turn_state).toBe("accepted");
	// Past the window: the trigger settles with the pending notice in its thread, no answer yet.
	offsetMs = 2 * MINUTE;
	await until(() => db.inbox.turnRow(opRef)?.turn_state === "done", "turn did not settle after the window");
	const pendingNoticeId = deterministicBindHoldDeliveryId(originKey, triggerId, TERMINAL_TEXT_PENDING);
	expect(rows().filter((row) => !legacyNotice || row.deliveryId !== legacyId)).toEqual([
		{
			deliveryId: pendingNoticeId,
			payload: expect.objectContaining({
				text: expect.stringContaining("will post it here once it arrives"),
				replyToMessageId: triggerId,
			}),
		},
	]);
	expect(db.core.metaGet(lateKey)).toBeDefined();

	// The answer is saved while the gateway is down; the restarted gateway's sweep posts it.
	port.pending.delete(opRef);
	offsetMs += 2 * MINUTE;
	await restart();
	const answerId = deterministicTerminalDeliveryId(
		originKey,
		triggerId,
		slot === "notice" || slot === "pruned" || slot === "korean notice" || slot === "internal notice" ? 1 : 0,
	);
	if (slot === "pruned") expect(db.outbox.get(legacyId)).toBeUndefined();
	await until(() => rows().some((row) => row.deliveryId === answerId), "late answer was not posted");
	await until(() => db.core.metaGet(lateKey) === undefined, "late watch was not cleared");
	expect(rows().find((row) => row.deliveryId === answerId)?.payload).toMatchObject({
		text: answer,
		replyToMessageId: triggerId,
	});
	expect(db.outbox.get(pendingNoticeId)?.state).toBe("expired");

	// A crash between the post and clearing the watch replays the probe after the next restart.
	db.core.metaSet(
		lateKey,
		JSON.stringify({ since: personaNow() - 4 * MINUTE, probes: 1, nextProbeAt: 0, noticed: true }),
	);
	const prune = () => db.transaction((tx) => db.outbox.prune(tx, 7 * 86400000, Date.now() + 8 * 86400000));
	db.transaction((tx) => db.outbox.confirm(tx, answerId));
	prune();
	expect(db.outbox.get(answerId)?.state).toBe("confirmed");
	await restart();
	await until(() => db.core.metaGet(lateKey) === undefined, "replayed late watch was not cleared");
	const delivered = rows();
	expect(delivered.filter((row) => row.payload.text === answer)).toHaveLength(1);
	expect(delivered.filter((row) => row.deliveryId === pendingNoticeId)).toHaveLength(1);
	expect(delivered).toHaveLength(legacyNotice && slot !== "pruned" && slot !== "matching answer" ? 3 : 2);
	expect(db.inbox.recallRows().filter((row) => row.origin_key === originKey && row.text.includes(answer))).toHaveLength(
		1,
	);
	expect(port.sendAttempts.filter((send) => send.opRef === opRef)).toHaveLength(1);
	prune();
	expect(db.outbox.get(answerId)).toBeUndefined();
}, 60_000);

test.each([
	"expired",
	"pending",
] as const)("an unconfirmed adopted legacy fallback still ends with the loss notice (%s receipt)", async (receiptState) => {
	home = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-late-legacy-loss-")));
	const workspace = join(home, "workspace");
	await mkdir(workspace, { recursive: true });
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const origin = { platform: "slack", kind: "channel", conversationId: "C1" } as const;
	const originKey = "slack/channel/C1";
	const triggerId = "C1:1796642202.765720";
	const opRef = "gw-p-late-legacy-loss";
	const port = new PendingOutputPort({ onBind: (input) => `session-${input.epoch}` });
	let offsetMs = 0;
	const personaNow = () => Date.now() + offsetMs;
	let db = await Store.open(config.dbPath);
	const bound = await port.bind({ originKey, epoch: 0, repo: workspace });
	expect(db.transaction((tx) => db.bindings.bindAtEpoch(tx, originKey, bound.sessionId, 0))).toBe(true);
	const sentAt = new Date(Date.now() - MINUTE).toISOString();
	db.transaction((tx) => {
		db.inbox.contextRecord(tx, {
			messageId: triggerId,
			originKey,
			authorId: "U1",
			body: "question",
			receivedAt: sentAt,
		});
		db.inbox.enqueue(tx, {
			messageId: triggerId,
			originKey,
			originRefJson: JSON.stringify(origin),
			body: "question",
			engagementJson: JSON.stringify({ mentioned: true, group: true, authorId: "U1" }),
			receivedAt: sentAt,
		});
		db.inbox.bindTurn(tx, {
			messageId: triggerId,
			originKey,
			epoch: 0,
			opRef,
			sessionId: bound.sessionId,
			dispatchedAt: sentAt,
		});
		db.inbox.markSendAttempted(tx, opRef, [triggerId], sentAt);
		db.inbox.turnAccept(tx, opRef);
	});
	port.seedAcceptedSend({ sessionId: bound.sessionId, repo: workspace, text: "question", opRef });
	port.complete(opRef, "LATE-ANSWER");
	port.pending.add(opRef);
	const legacyId = deterministicTerminalDeliveryId(originKey, triggerId, 0);
	db.transaction((tx) => {
		db.inbox.claimTerminal(tx, opRef, 0, legacyId);
		db.outbox.enqueue(tx, {
			deliveryId: legacyId,
			turnId: "legacy-turn",
			originKey,
			payloadJson: JSON.stringify({
				text: EN_CATALOG["turn.completed.text_unrecoverable"],
				replyToMessageId: triggerId,
			}),
		});
		if (receiptState === "expired") for (let attempt = 0; attempt < 5; attempt++) db.outbox.fail(tx, legacyId);
		db.inbox.turnComplete(tx, opRef);
	});
	const start = async (database: Store) => {
		server = await startUnixServer({
			config,
			database,
			sessionPort: port,
			workspace,
			personaNow,
			onStop: () => database.close(),
		});
	};
	const restart = async () => {
		await server?.stop("restart");
		server = undefined;
		db = await Store.open(config.dbPath);
		await start(db);
	};
	const lateKey = `terminal-text-late:${originKey}#${opRef}`;
	await start(db);
	await until(() => db.core.metaGet(lateKey) !== undefined, "unconfirmed legacy notice was not adopted", 3000);
	offsetMs += 31 * MINUTE;
	await restart();
	await until(() => db.core.metaGet(lateKey) === undefined, "unconfirmed legacy watch was not retired");
	const lostId = deterministicBindHoldDeliveryId(originKey, triggerId, "terminal_text_lost");
	const rows = db.outbox.list({}).filter((row) => row.originKey === originKey);
	const lost = rows.find((row) => row.deliveryId === lostId);
	expect(lost).toBeDefined();
	expect(lost?.payloadJson).toContain("could not retrieve that session's answer");
	expect(lost?.state).not.toBe("expired");
	expect(db.outbox.get(legacyId)?.state).toBe("expired");
	expect(rows.some((row) => row.deliveryId === deterministicTerminalDeliveryId(originKey, triggerId, 1))).toBe(false);
}, 60_000);

test("a pending notice queued before a crash is expired when recovery delivers the answer", async () => {
	home = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-late-crash-notice-")));
	const workspace = join(home, "workspace");
	await mkdir(workspace, { recursive: true });
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const origin = { platform: "slack", kind: "channel", conversationId: "C1" } as const;
	const originKey = "slack/channel/C1";
	const triggerId = "C1:1796642202.765721";
	const opRef = "gw-p-late-crash-notice";
	const port = new PendingOutputPort({ onBind: (input) => `session-${input.epoch}` });
	const db = await Store.open(config.dbPath);
	const bound = await port.bind({ originKey, epoch: 0, repo: workspace });
	expect(db.transaction((tx) => db.bindings.bindAtEpoch(tx, originKey, bound.sessionId, 0))).toBe(true);
	const sentAt = new Date(Date.now() - MINUTE).toISOString();
	const pendingNoticeId = deterministicBindHoldDeliveryId(originKey, triggerId, TERMINAL_TEXT_PENDING);
	db.transaction((tx) => {
		db.inbox.contextRecord(tx, {
			messageId: triggerId,
			originKey,
			authorId: "U1",
			body: "question",
			receivedAt: sentAt,
		});
		db.inbox.enqueue(tx, {
			messageId: triggerId,
			originKey,
			originRefJson: JSON.stringify(origin),
			body: "question",
			engagementJson: JSON.stringify({ mentioned: true, group: true, authorId: "U1" }),
			receivedAt: sentAt,
		});
		db.inbox.bindTurn(tx, {
			messageId: triggerId,
			originKey,
			epoch: 0,
			opRef,
			sessionId: bound.sessionId,
			dispatchedAt: sentAt,
		});
		db.inbox.markSendAttempted(tx, opRef, [triggerId], sentAt);
		db.inbox.turnAccept(tx, opRef);
		db.outbox.enqueue(tx, {
			deliveryId: pendingNoticeId,
			turnId: "pending-notice",
			originKey,
			payloadJson: JSON.stringify({
				text: EN_CATALOG["turn.completed.text_pending"],
				replyToMessageId: triggerId,
			}),
		});
	});
	port.seedAcceptedSend({ sessionId: bound.sessionId, repo: workspace, text: "question", opRef });
	port.complete(opRef, "RECOVERED-ANSWER");
	server = await startUnixServer({
		config,
		database: db,
		sessionPort: port,
		workspace,
		onStop: () => db.close(),
	});
	const answerId = deterministicTerminalDeliveryId(originKey, triggerId, 0);
	await until(() => db.inbox.turnRow(opRef)?.turn_state === "done", "recovered turn did not settle");
	await until(() => db.outbox.get(answerId) !== undefined, "recovered answer was not queued");
	expect(db.outbox.get(pendingNoticeId)?.state).toBe("expired");
	const answer = db.outbox.get(answerId);
	expect(answer && JSON.parse(answer.payloadJson)).toMatchObject({
		text: "RECOVERED-ANSWER",
		replyToMessageId: triggerId,
	});
	expect(db.core.metaGet(`terminal-text-late:${originKey}#${opRef}`)).toBeUndefined();
	expect(db.outbox.listUndelivered(24 * 60 * MINUTE, Date.now(), true).map((row) => row.deliveryId)).toEqual([
		answerId,
	]);
}, 60_000);

test("the documented rollback gate detects late watches even after their triggers settle", async () => {
	const runbook = await Bun.file(new URL("../../../docs/runbooks/gajaeway-v1.md", import.meta.url)).text();
	const sql = runbook.match(/```sql\n(-- rollback quiescence\n[\s\S]*?)```/)?.[1];
	expect(sql).toBeDefined();
	if (!sql) throw new Error("rollback quiescence query is missing");
	const db = new Database(":memory:");
	try {
		db.exec("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)");
		db.exec("CREATE TABLE inbound_messages (turn_role TEXT, turn_state TEXT)");
		db.exec("INSERT INTO inbound_messages VALUES ('trigger', 'done')");
		db.query("INSERT INTO meta VALUES (?, ?)").run("terminal-text-late:slack/channel/C1#op", "{}");
		expect(db.query(sql).get()).toEqual({ open_turns: 0, late_result_watches: 1 });
		db.exec("DELETE FROM meta");
		expect(db.query(sql).get()).toEqual({ open_turns: 0, late_result_watches: 0 });
		db.exec("INSERT INTO inbound_messages VALUES ('trigger', 'accepted')");
		expect(db.query(sql).get()).toEqual({ open_turns: 1, late_result_watches: 0 });
	} finally {
		db.close();
	}
});

test("loopback pending text completes the original request instead of leaving its waiter stranded", async () => {
	home = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-late-loopback-")));
	const workspace = join(home, "workspace");
	await mkdir(workspace, { recursive: true });
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		dmPolicy: "open",
	};
	const db = await Store.open(config.dbPath);
	let opRef = "";
	const port = new PendingOutputPort({
		onSend: (input, fake) => {
			opRef = input.opRef;
			port.pending.add(opRef);
			fake.complete(opRef, "");
		},
	});
	attachTestBrokerOwnership(db, port, join(home, "agent"));
	let offsetMs = 0;
	server = await startUnixServer({
		config,
		database: db,
		sessionPort: port,
		workspace,
		personaNow: () => Date.now() + offsetMs,
		onStop: () => db.close(),
	});
	const frames: Array<{
		type: string;
		id?: string;
		event?: string;
		result?: { turnId?: string };
		payload?: { turnId?: string; final?: boolean; text?: string };
	}> = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: config.socketPath,
		socket: {
			data(_socket, data) {
				buffered += data.toString();
				let end = buffered.indexOf("\n");
				while (end >= 0) {
					frames.push(JSON.parse(buffered.slice(0, end)));
					buffered = buffered.slice(end + 1);
					end = buffered.indexOf("\n");
				}
			},
		},
	});
	try {
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await until(() => frames.some((frame) => frame.type === "negotiated"), "client did not negotiate");
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: "question",
				verb: "chat.send",
				params: {
					origin: { platform: "loopback", kind: "loopback", conversationId: "loopback" },
					text: "question",
				},
			})}\n`,
		);
		await until(() => db.core.metaGet(`terminal_text_miss:${opRef}`) !== undefined, "first miss was not recorded");
		const turnId = frames.find((frame) => frame.type === "response" && frame.id === "question")?.result?.turnId;
		expect(turnId).toBeString();
		offsetMs = 2 * MINUTE;
		await until(() => db.inbox.turnRow(opRef)?.turn_state === "done", "pending turn did not settle");
		await until(
			() =>
				frames.some(
					(frame) => frame.event === "chat.message" && frame.payload?.turnId === turnId && frame.payload?.final,
				),
			"original loopback request was not completed",
		);
		const completions = frames.filter(
			(frame) => frame.event === "chat.message" && frame.payload?.turnId === turnId && frame.payload?.final,
		);
		expect(completions).toHaveLength(1);
		expect(db.core.metaGet(`terminal-text-late:${db.inbox.turnRow(opRef)?.origin_key}#${opRef}`)).toBeUndefined();
		expect(completions[0]).toMatchObject({ id: "question", payload: { text: TERMINAL_TEXT_UNRECOVERABLE_NOTICE } });
	} finally {
		socket.end();
	}
}, 60_000);
