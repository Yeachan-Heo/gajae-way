import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayConfig } from "../src/config";
import { TERMINAL_TEXT_PENDING } from "../src/orchestrator/persona-session";
import { deterministicTerminalDeliveryId } from "../src/orchestrator/tail-runner";
import { deterministicBindHoldDeliveryId, type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { ScriptedSessionPort } from "./session-port.fake";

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

	override async fetchWorkerOutput(input: Parameters<ScriptedSessionPort["fetchWorkerOutput"]>[0]) {
		if (this.pending.has(input.opRef)) return { status: "absent", code: "output_pending" } as const;
		return await super.fetchWorkerOutput(input);
	}
}

async function until(check: () => boolean, message: string, timeoutMs = 15_000): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (!check() && Date.now() < deadline) await Bun.sleep(10);
	expect(check(), message).toBe(true);
}

test("a Slack answer saved after the recovery window reaches the trigger's thread once, across restarts", async () => {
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
	port.complete(opRef, "LATE-ANSWER");
	port.pending.add(opRef);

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
	await start(db);
	await until(() => db.core.metaGet(`terminal_text_miss:${opRef}`) !== undefined, "first miss was not recorded");
	expect(db.inbox.turnRow(opRef)?.turn_state).toBe("accepted");
	// Past the window: the trigger settles with the pending notice in its thread, no answer yet.
	offsetMs = 2 * MINUTE;
	await until(() => db.inbox.turnRow(opRef)?.turn_state === "done", "turn did not settle after the window");
	const pendingNoticeId = deterministicBindHoldDeliveryId(originKey, triggerId, TERMINAL_TEXT_PENDING);
	expect(rows()).toEqual([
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
	const answerId = deterministicTerminalDeliveryId(originKey, triggerId, 0);
	await until(() => rows().some((row) => row.deliveryId === answerId), "late answer was not posted");
	await until(() => db.core.metaGet(lateKey) === undefined, "late watch was not cleared");
	expect(rows().find((row) => row.deliveryId === answerId)?.payload).toMatchObject({
		text: "LATE-ANSWER",
		replyToMessageId: triggerId,
	});

	// A crash between the post and clearing the watch replays the probe after the next restart.
	db.core.metaSet(
		lateKey,
		JSON.stringify({ since: personaNow() - 4 * MINUTE, probes: 1, nextProbeAt: 0, noticed: true }),
	);
	await restart();
	await until(() => db.core.metaGet(lateKey) === undefined, "replayed late watch was not cleared");
	const delivered = rows();
	expect(delivered.filter((row) => row.payload.text === "LATE-ANSWER")).toHaveLength(1);
	expect(delivered.filter((row) => row.deliveryId === pendingNoticeId)).toHaveLength(1);
	expect(delivered).toHaveLength(2);
	expect(port.sendAttempts.filter((send) => send.opRef === opRef)).toHaveLength(1);
}, 60_000);
