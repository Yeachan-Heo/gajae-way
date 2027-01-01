import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { RuntimeCycleProjector } from "../src/ops/cycle";
import { OriginSilentAlerter } from "../src/ops/origin-silent";
import {
	completeInboundTurn,
	deterministicBindHoldDeliveryId,
	linkOpenEscalatedHoldNotices,
	PersonaSessionManager,
	sealTerminalPlan,
	UNRESOLVED_HOLD_ESCALATED,
} from "../src/orchestrator/persona-session";
import { Store } from "../src/store";
import {
	attachTestBrokerOwnership,
	createOwnedSessionFixture,
	initializeTestBrokerAuthority,
	ScriptedSessionPort,
} from "./session-port.fake";

const NOW = Date.parse("2026-12-01T12:00:00Z");
const ORIGIN = "discord/channel/source";
const OWNER = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
let home = "";
let db: Store;
afterEach(async () => {
	db?.close();
	if (home) await rm(home, { recursive: true, force: true });
});
async function seed(state: "bound" | "accepted", attempted = true, broker?: "owned" | "journaled") {
	home = await mkdtemp(join(tmpdir(), "inbox-reconcile-"));
	db = await Store.open(join(home, "gateway.db"));
	const authority = broker ? initializeTestBrokerAuthority(db, join(home, "agent")) : undefined;
	if (authority)
		await createOwnedSessionFixture(db, authority, {
			sessionId: "session",
			originKey: ORIGIN,
			epoch: 0,
			repo: join(home, "workspace"),
		});
	db.transaction((tx) => {
		db.inbox.enqueue(tx, {
			messageId: "old",
			originKey: ORIGIN,
			originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "source" }),
			body: "private task",
			receivedAt: "2026-11-01T00:00:00Z",
		});
		if (!authority) db.bindings.bindAtEpoch(tx, ORIGIN, "session", 0);
		if (authority && broker === "journaled")
			db.bindings.beginBrokerOperation(tx, authority, {
				operation: "turn.prompt",
				scope: JSON.stringify(["session", "op-old"]),
				operationRef: "op-old",
				requestJson: "{}",
			});
		db.inbox.bindTurn(tx, { messageId: "old", originKey: ORIGIN, epoch: 0, opRef: "op-old", sessionId: "session" });
		if (attempted) db.inbox.markSendAttempted(tx, "op-old");
		if (state === "accepted") db.inbox.turnAccept(tx, "op-old");
	});
	return authority;
}
function sweep() {
	return new OriginSilentAlerter(db, () => OWNER).sweep(NOW);
}
function receipt() {
	return db.inbox.reconciliationReceipts()[0];
}

test("#935 journal evidence overrides a missing send stamp", async () => {
	await seed("bound", false, "journaled");
	sweep();
	expect(receipt()).toMatchObject({ outcome: "held", evidence: { promptJournalPresent: true } });
	expect(db.inbox.pendingOldest(ORIGIN)).toBeUndefined();
});

const link = `escalation-notice-delivery:${deterministicBindHoldDeliveryId(ORIGIN, "old", UNRESOLVED_HOLD_ESCALATED)}`;

test("#935 confirmed interim prefix cannot settle a still-running or interrupted callback", async () => {
	await seed("accepted");
	db.transaction((tx) => {
		db.inbox.claimTerminal(tx, "op-old", 0, "interim");
		db.outbox.create(tx, { deliveryId: "interim", turnId: "op-old", originKey: ORIGIN, payloadJson: "{}" });
		db.outbox.confirm(tx, "interim");
	});
	sweep();
	expect(db.inbox.turnRow("op-old")?.state).toBe("pending");
	expect(receipt()?.outcome).toBe("held");
	expect(db.transaction((tx) => db.inbox.turnComplete(tx, "op-old"))).toBe(1);
});

test("#935 boot repair releases stale notice links for completed triggers", async () => {
	await seed("accepted");
	db.core.metaSet(link, "op-old");
	linkOpenEscalatedHoldNotices(db);
	expect(db.core.metaGet(link)).toBe("op-old");
	db.transaction((tx) => db.inbox.turnComplete(tx, "op-old"));
	linkOpenEscalatedHoldNotices(db);
	expect(db.core.metaGet(link)).toBeUndefined();
});

test("#935 exact confirmed terminal delivery reconciles accepted item without replay", async () => {
	await seed("accepted");
	db.core.metaSet(link, "op-old");
	db.transaction((tx) => {
		db.inbox.claimTerminal(tx, "op-old", 0, "answer");
		db.outbox.create(tx, { deliveryId: "answer", turnId: "op-old", originKey: ORIGIN, payloadJson: "{}" });
		db.outbox.confirm(tx, "answer");
	});
	sealTerminalPlan(db, "op-old");
	new OriginSilentAlerter(db, () => OWNER, {
		ownsTurn: (origin, op) => origin === ORIGIN && op === "op-old",
	}).sweep(NOW);
	expect(db.inbox.turnRow("op-old")?.state).toBe("pending");
	expect(receipt()).toBeUndefined();
	expect(db.core.metaGet(link)).toBe("op-old");
	sweep();
	expect(db.inbox.turnRow("op-old")?.state).toBe("done");
	expect(db.core.metaGet(link)).toBeUndefined();
	expect(receipt()).toMatchObject({
		outcome: "delivered",
		messageId: "old",
		opRef: "op-old",
		checkedAt: new Date(NOW).toISOString(),
		nextCheckAt: null,
	});
	expect(db.inbox.pendingOldest(ORIGIN)).toBeUndefined();
});

test("#935 proven unsent bound item requeues once across concurrent stores and restart", async () => {
	await seed("bound", false);
	const second = await Store.open(join(home, "gateway.db"));
	try {
		sweep();
		new OriginSilentAlerter(second, () => OWNER).sweep(NOW);
	} finally {
		second.close();
	}
	expect(db.inbox.pendingOldest(ORIGIN)?.message_id).toBe("old");
	expect(receipt()).toMatchObject({ outcome: "requeued", sourceEpoch: 0 });
	expect(db.core.metaGet(`fresh_turn_attempt:${ORIGIN}:0:old`)).toBe("1");
	db.close();
	db = await Store.open(join(home, "gateway.db"));
	sweep();
	expect(db.core.metaGet(`fresh_turn_attempt:${ORIGIN}:0:old`)).toBe("1");
	expect(db.inbox.reconciliationReceipts()).toHaveLength(1);
});

for (const delivered of [true, false]) {
	test(`#951 same-epoch retry can settle but cannot replay again (delivered=${delivered})`, async () => {
		const authority = await seed("bound", false, delivered ? "owned" : undefined);
		sweep();
		db.transaction((tx) => {
			db.inbox.bindTurn(tx, { messageId: "old", originKey: ORIGIN, epoch: 0, opRef: "retry", sessionId: "session" });
			if (!authority) return;
			db.bindings.beginBrokerOperation(tx, authority, {
				operation: "turn.prompt",
				scope: JSON.stringify(["session", "retry"]),
				operationRef: "retry",
				requestJson: "{}",
			});
			db.inbox.markSendAttempted(tx, "retry");
			db.inbox.turnAccept(tx, "retry");
			db.inbox.claimTerminal(tx, "retry", 0, "answer");
			db.outbox.create(tx, { deliveryId: "answer", turnId: "retry", originKey: ORIGIN, payloadJson: "{}" });
			db.outbox.confirm(tx, "answer");
		});
		if (delivered) sealTerminalPlan(db, "retry");
		db.close();
		db = await Store.open(join(home, "gateway.db"));
		if (delivered) {
			// The restarted host knows the session but has lost the retry operation.
			const port = attachTestBrokerOwnership(db, new ScriptedSessionPort(), join(home, "agent"));
			port.setSessionState("session", { repo: join(home, "workspace"), live: true });
			const manager = new PersonaSessionManager({
				database: db,
				port,
				instanceId: "restart",
				repo: join(home, "workspace"),
				onTurnStart: () => ({ text: "private task" }),
			});
			try {
				await manager.recover();
				expect(port.statusReads.some((read) => read.opRef === "retry")).toBe(true);
				new OriginSilentAlerter(db, () => OWNER, {
					ownsTurn: (origin, op) => manager.ownsTurn(origin, op),
				}).sweep(NOW);
				expect(db.inbox.turnRow("retry")?.state).toBe("done");
				expect(port.sendAttempts).toHaveLength(0);
			} finally {
				await manager.stop();
			}
		} else sweep();
		expect(sweep()).toHaveLength(0);
		expect(db.inbox.turnRow("retry")?.state).toBe(delivered ? "done" : "pending");
		expect(db.core.metaGet(`fresh_turn_attempt:${ORIGIN}:0:old`)).toBe("1");
		const receipts = db.inbox.reconciliationReceipts();
		expect(receipts).toHaveLength(2);
		expect(receipts.find((item) => item.opRef === "retry")?.outcome).toBe(delivered ? "delivered" : "held");
		expect(receipts.find((item) => item.opRef === "op-old")?.outcome).toBe("requeued");
	});
}

test("#951 a held steer stays with steer recovery after its trigger completes", async () => {
	await seed("accepted");
	const steer = { messageId: "steer", epoch: 0, opRef: "op-old" };
	db.transaction((tx) => {
		db.inbox.enqueue(tx, {
			messageId: steer.messageId,
			originKey: ORIGIN,
			originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "source" }),
			body: "follow-up",
			receivedAt: "2026-11-01T00:01:00Z",
		});
		expect(db.inbox.steerIssued(tx, steer)).toBe(true);
		expect(completeInboundTurn(db, tx, steer.opRef)).toBe(1);
	});
	expect(sweep().some((entry) => entry.payload?.text.startsWith("[inbox unresolved]"))).toBe(false);
	expect(db.inbox.steersHeldAfterTerminal(ORIGIN).map((row) => row.message_id)).toEqual(["steer"]);
	db.transaction((tx) => expect(db.inbox.steerAccepted(tx, steer)).toBe(true));
	expect(db.inbox.steersHeldAfterTerminal(ORIGIN)).toHaveLength(0);
	expect(db.inbox.reconciliationReceipts()).toHaveLength(0);
});

test("#951 batch rotates past 100 owned turns across restart", async () => {
	await seed("bound", false);
	db.transaction((tx) => {
		for (let i = 0; i < 100; i++) {
			const originKey = `discord/channel/${i}`;
			const messageId = `live-${i}`;
			db.inbox.enqueue(tx, {
				messageId,
				originKey,
				originRefJson: "{}",
				body: "busy",
				receivedAt: "2026-10-01T00:00:00Z",
			});
			db.inbox.bindTurn(tx, { messageId, originKey, epoch: 0, opRef: messageId, sessionId: `session-${i}` });
		}
	});
	const rotate = () =>
		new OriginSilentAlerter(db, () => undefined, { ownsTurn: (_, op) => op.startsWith("live-") }).sweep(NOW);
	rotate();
	expect(receipt()).toBeUndefined();
	db.close();
	db = await Store.open(join(home, "gateway.db"));
	rotate();
	expect(receipt()).toMatchObject({ opRef: "op-old", outcome: "requeued" });
});

test("#951 queued startup recovery settles legacy claims without a stale item notice", async () => {
	await seed("accepted", true, "journaled");
	db.transaction((tx) => {
		db.inbox.claimTerminal(tx, "op-old", 0, "answer");
		db.outbox.create(tx, { deliveryId: "answer", turnId: "op-old", originKey: ORIGIN, payloadJson: "{}" });
		db.outbox.confirm(tx, "answer");
	});
	// Restart with only the legacy claim and confirmation, before any reconciliation sweep.
	db.close();
	db = await Store.open(join(home, "gateway.db"));
	const port = attachTestBrokerOwnership(db, new ScriptedSessionPort(), join(home, "agent"));
	port.setSessionState("session", { repo: join(home, "workspace"), live: true });
	port.seedOperation("op-old", "session", "terminal_ok", "answer");
	const manager = new PersonaSessionManager({
		database: db,
		port,
		instanceId: "startup",
		repo: join(home, "workspace"),
		onTurnStart: () => ({ text: "private task" }),
	});
	try {
		const recovering = manager.recover();
		const transitions = new OriginSilentAlerter(db, () => OWNER, {
			ownsTurn: (origin, op) => manager.ownsTurn(origin, op),
		}).sweep(NOW);
		await recovering;
		expect(transitions.some((entry) => entry.payload?.text.startsWith("[inbox unresolved]"))).toBe(false);
		expect(port.sendAttempts).toHaveLength(0);
		expect(receipt()).toBeUndefined();
		expect(db.inbox.turnRow("op-old")?.state).toBe("done");
	} finally {
		await manager.stop();
	}
});

for (const noticePosted of [false, true]) {
	test(`#951 legacy terminal recovery repairs a persisted hold (noticePosted=${noticePosted})`, async () => {
		await seed("accepted", true, "journaled");
		db.transaction((tx) => {
			db.inbox.claimTerminal(tx, "op-old", 0, "answer");
			db.outbox.create(tx, { deliveryId: "answer", turnId: "op-old", originKey: ORIGIN, payloadJson: "{}" });
			db.outbox.confirm(tx, "answer");
		});
		// A base-version crash left confirmed claims but no terminal-plan seal.
		const notice = sweep().find((entry) => entry.payload?.text.startsWith("[inbox unresolved]"));
		expect(notice).toBeDefined();
		if (!notice) throw new Error("missing unresolved notice");
		const noticeId = notice.deliveryId;
		expect(receipt()?.outcome).toBe("held");
		expect(db.outbox.get(noticeId)?.state).toBe("pending");
		expect(() =>
			db.transaction((tx) => {
				sealTerminalPlan(db, "op-old");
				completeInboundTurn(db, tx, "op-old");
				expect(receipt()?.outcome).toBe("delivered");
				throw new Error("rollback recovery");
			}),
		).toThrow("rollback recovery");
		expect(db.inbox.turnRow("op-old")?.state).toBe("pending");
		expect(receipt()?.outcome).toBe("held");
		expect(db.outbox.get(noticeId)?.state).toBe("pending");
		if (noticePosted) db.transaction((tx) => db.outbox.confirm(tx, noticeId));
		db.close();
		db = await Store.open(join(home, "gateway.db"));
		const port = attachTestBrokerOwnership(db, new ScriptedSessionPort(), join(home, "agent"));
		port.setSessionState("session", { repo: join(home, "workspace"), live: true });
		port.seedOperation("op-old", "session", "terminal_ok", "answer");
		const manager = new PersonaSessionManager({
			database: db,
			port,
			instanceId: "restart",
			repo: join(home, "workspace"),
			onTurnStart: () => ({
				text: "private task",
				onTerminal: async ({ text }) => {
					expect(text).toBe("answer");
				},
			}),
		});
		try {
			await manager.recover();
			expect(port.sendAttempts).toHaveLength(0);
			expect(db.inbox.turnRow("op-old")?.state).toBe("done");
			expect(receipt()).toMatchObject({
				outcome: "delivered",
				reason: "exact_terminal_deliveries_confirmed",
				intervention: null,
				evidence: { turnState: "done", terminalDeliveryIds: ["answer"] },
			});
			expect(db.outbox.get(noticeId)?.state).toBe(noticePosted ? "confirmed" : "expired");
		} finally {
			await manager.stop();
		}
		db.close();
		db = await Store.open(join(home, "gateway.db"));
		expect(receipt()?.outcome).toBe("delivered");
		expect(db.outbox.get(noticeId)?.state).toBe(noticePosted ? "confirmed" : "expired");
		expect(sweep().some((entry) => entry.payload?.text.startsWith("[inbox unresolved]"))).toBe(false);
		expect(db.inbox.reconciliationReceipts()).toHaveLength(1);
	});
}

test("#951 a sealed trigger with an auxiliary summon-mirror claim settles on stale reconciliation after every numeric part confirms", async () => {
	await seed("accepted");
	const mirrorId = "summon-mirror-answer";
	const mirrorOrigin = "discord/channel/parent";
	db.transaction((tx) => {
		// The mirror receipt is linked before the terminal plan seals, matching the
		// opted-in thread-root summon ordering.
		db.inbox.linkSummonMirror(tx, "op-old", mirrorId);
		for (const [part, deliveryId] of ["answer-0", "answer-1"].entries()) {
			db.inbox.claimTerminal(tx, "op-old", part, deliveryId);
			db.outbox.create(tx, { deliveryId, turnId: "op-old", originKey: ORIGIN, payloadJson: "{}" });
			db.outbox.confirm(tx, deliveryId);
		}
		db.outbox.create(tx, { deliveryId: mirrorId, turnId: "op-old", originKey: mirrorOrigin, payloadJson: "{}" });
		db.outbox.confirm(tx, mirrorId);
		sealTerminalPlan(db, "op-old");
	});
	expect(JSON.parse(db.inbox.turnRow("op-old")?.terminal_delivery_id ?? "null")).toEqual({
		0: "answer-0",
		1: "answer-1",
		"summon-mirror": mirrorId,
	});
	// Crash after sealing and before completion: stale reconciliation must accept
	// the sealed numeric slots and preserve the auxiliary mirror claim.
	db.close();
	db = await Store.open(join(home, "gateway.db"));
	const transitions = sweep();
	expect(transitions.some((entry) => entry.payload?.text.startsWith("[inbox unresolved]"))).toBe(false);
	expect(db.inbox.turnRow("op-old")?.state).toBe("done");
	expect(receipt()).toMatchObject({
		outcome: "delivered",
		reason: "exact_terminal_deliveries_confirmed",
		intervention: null,
		evidence: { turnState: "accepted", terminalDeliveryIds: ["answer-0", "answer-1"] },
	});
	expect(db.outbox.get(mirrorId)?.state).toBe("confirmed");
});

test("#951 a sealed trigger left pending across restart settles on sweep after every part confirms", async () => {
	await seed("accepted");
	db.transaction((tx) => {
		for (const [part, deliveryId] of ["answer-0", "answer-1"].entries()) {
			db.inbox.claimTerminal(tx, "op-old", part, deliveryId);
			db.outbox.create(tx, { deliveryId, turnId: "op-old", originKey: ORIGIN, payloadJson: "{}" });
		}
		sealTerminalPlan(db, "op-old");
	});
	db.close();
	db = await Store.open(join(home, "gateway.db"));
	const notice = sweep().find((entry) => entry.payload?.text.startsWith("[inbox unresolved]"));
	if (!notice) throw new Error("missing unresolved notice");
	db.transaction((tx) => db.outbox.confirm(tx, "answer-0"));
	expect(sweep()).toHaveLength(0);
	expect(db.inbox.turnRow("op-old")?.state).toBe("pending");
	expect(receipt()?.outcome).toBe("held");
	db.transaction((tx) => db.outbox.confirm(tx, "answer-1"));
	sweep();
	expect(db.inbox.turnRow("op-old")?.state).toBe("done");
	expect(db.inbox.reconciliationReceipts()).toHaveLength(1);
	expect(receipt()).toMatchObject({ outcome: "delivered", evidence: { turnState: "done" } });
	expect(db.outbox.get(notice.deliveryId)?.state).toBe("expired");
});

test("#951 late outbox confirmation repairs a completed turn's persisted hold only after every part", async () => {
	await seed("accepted");
	const notice = sweep().find((entry) => entry.payload?.text.startsWith("[inbox unresolved]"));
	expect(notice).toBeDefined();
	if (!notice) throw new Error("missing unresolved notice");
	const noticeId = notice.deliveryId;
	expect(receipt()?.outcome).toBe("held");
	db.transaction((tx) => {
		for (const [part, deliveryId] of ["answer-0", "answer-1"].entries()) {
			db.inbox.claimTerminal(tx, "op-old", part, deliveryId);
			db.outbox.create(tx, { deliveryId, turnId: "op-old", originKey: ORIGIN, payloadJson: "{}" });
		}
		sealTerminalPlan(db, "op-old");
		expect(completeInboundTurn(db, tx, "op-old")).toBe(1);
	});
	expect(db.inbox.turnRow("op-old")?.state).toBe("done");
	expect(receipt()?.outcome).toBe("held");
	expect(db.outbox.get(noticeId)?.state).toBe("pending");
	db.close();
	db = await Store.open(join(home, "gateway.db"));
	expect(receipt()?.outcome).toBe("held");
	expect(db.outbox.get(noticeId)?.state).toBe("pending");
	db.transaction((tx) => db.outbox.confirm(tx, "answer-0"));
	expect(db.outbox.get("answer-0")?.state).toBe("confirmed");
	expect(db.outbox.get("answer-1")?.state).toBe("pending");
	expect(receipt()?.outcome).toBe("held");
	expect(db.outbox.get(noticeId)?.state).toBe("pending");
	db.transaction((tx) => db.outbox.confirm(tx, "answer-1"));
	expect(receipt()).toMatchObject({
		outcome: "delivered",
		reason: "exact_terminal_deliveries_confirmed",
		intervention: null,
		evidence: { turnState: "done", terminalDeliveryIds: ["answer-0", "answer-1"] },
	});
	expect(db.outbox.get(noticeId)?.state).toBe("expired");
	db.close();
	db = await Store.open(join(home, "gateway.db"));
	expect(receipt()?.outcome).toBe("delivered");
	expect(db.outbox.get(noticeId)?.state).toBe("expired");
	expect(db.inbox.reconciliationReceipts()).toHaveLength(1);
});

for (const control of ["setModel", "setServiceTier"] as const) {
	for (const outcome of ["success", "failure"] as const) {
		test(`#951 sweep defers live ${control} await on ${outcome} without stranding the actor`, async () => {
			home = await mkdtemp(join(tmpdir(), "inbox-reconcile-live-"));
			db = await Store.open(join(home, "gateway.db"));
			const port = attachTestBrokerOwnership(db, new ScriptedSessionPort(), join(home, "agent"));
			let entered!: () => void;
			const waiting = new Promise<void>((resolve) => {
				entered = resolve;
			});
			let release!: () => void;
			const paused = new Promise<void>((resolve) => {
				release = resolve;
			});
			let calls = 0;
			port[control] = async () => {
				if (++calls === 1) {
					entered();
					await paused;
					if (outcome === "failure") throw new Error("transient control failure");
				}
				return { changed: true };
			};
			const timers: Array<() => void> = [];
			const released: string[] = [];
			const manager = new PersonaSessionManager({
				database: db,
				port,
				instanceId: "reconcile-test",
				repo: join(home, "workspace"),
				now: () => NOW,
				log: () => {},
				setTimeout: (work) => {
					timers.push(work);
					return work;
				},
				clearTimeout: () => {},
				onTurnStart: ({ trigger }) => ({
					text: trigger.body,
					...(control === "setModel"
						? { effectiveModel: "provider/model" }
						: { effectiveServiceTier: "priority" as const }),
					onReleased: ({ turn }) => {
						released.push(turn.opRef);
					},
				}),
			});
			const alerter = new OriginSilentAlerter(db, () => OWNER, {
				ownsTurn: (originKey, opRef) => manager.ownsTurn(originKey, opRef),
			});
			db.transaction((tx) =>
				db.inbox.enqueue(tx, {
					messageId: "old",
					originKey: ORIGIN,
					originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "source" }),
					body: "private task",
					receivedAt: "2026-11-01T00:00:00Z",
				}),
			);
			const dispatch = manager.notifyInbound(ORIGIN);
			try {
				await waiting;
				const turn = db.inbox.nonterminalTurns(ORIGIN)[0]!;
				expect(db.inbox.sendAttempted(turn.opRef)).toBe(false);
				expect(manager.ownsTurn(ORIGIN, turn.opRef)).toBe(true);
				expect(manager.ownsTurn("other-origin", turn.opRef)).toBe(false);
				expect(manager.ownsTurn(ORIGIN, "other-op")).toBe(false);
				alerter.sweep(NOW);
				alerter.sweep(NOW + 1);
				expect(db.inbox.reconciliationReceipts()).toHaveLength(0);
				expect(db.inbox.turnRow(turn.opRef)?.turn_state).toBe("bound");
				expect(port.sendAttempts).toHaveLength(0);
				release();
				await dispatch;
				if (outcome === "failure") {
					expect(manager.state(ORIGIN)).toBe("idle");
					expect(manager.ownsTurn(ORIGIN, turn.opRef)).toBe(false);
					expect(released).toEqual([turn.opRef]);
					expect(db.inbox.pendingOldest(ORIGIN)?.message_id).toBe("old");
					expect(db.core.metaGet(`fresh_turn_attempt:${ORIGIN}:0:old`)).toBe("1");
					expect(timers).toHaveLength(1);
					timers[0]!();
					await manager.tick(ORIGIN);
					expect(calls).toBe(2);
					expect(port.sends[0]?.opRef).not.toBe(turn.opRef);
				} else {
					expect(port.sends[0]?.opRef).toBe(turn.opRef);
					expect(released).toHaveLength(0);
				}
				expect(port.sends).toHaveLength(1);
				expect(manager.state(ORIGIN)).toBe("turn-running");
			} finally {
				release();
				await dispatch;
				await manager.stop();
			}
		});
	}
}

test("#935 unknown admission remains held privately despite unrelated later reply and restart", async () => {
	await seed("accepted");
	db.transaction((tx) => {
		db.outbox.create(tx, { deliveryId: "unrelated", turnId: "other", originKey: ORIGIN, payloadJson: "{}" });
		db.outbox.confirm(tx, "unrelated");
	});
	const notices = sweep().filter((entry) => entry.payload?.text.startsWith("[inbox unresolved]"));
	expect(notices).toHaveLength(1);
	expect(notices[0]?.payload?.origin).toEqual(OWNER);
	expect(JSON.stringify(notices)).not.toContain("private task");
	expect(db.inbox.turnRow("op-old")?.turn_state).toBe("accepted");
	expect(receipt()).toMatchObject({ outcome: "held", reason: "admission_unknown", nextCheckAt: null });
	const cycle = new RuntimeCycleProjector(db, { queueDepth: 0 }).project(new Date(NOW));
	expect(cycle.silentOrigins.map((item) => item.originKey)).toContain(ORIGIN);
	expect(cycle.gates).toContain("origin_silent");
	db.close();
	db = await Store.open(join(home, "gateway.db"));
	expect(sweep()).toHaveLength(0);
	expect(db.inbox.reconciliationReceipts()).toHaveLength(1);
	expect(db.inbox.pendingOldest(ORIGIN)).toBeUndefined();
});

test("#935 changed binding fails closed even with unsent proof", async () => {
	await seed("bound", false);
	db.transaction((tx) => db.bindings.bindAtEpoch(tx, ORIGIN, "replacement", 0));
	sweep();
	expect(receipt()).toMatchObject({ outcome: "held", reason: "ownership_changed" });
	expect(db.inbox.turnRow("op-old")?.turn_state).toBe("bound");
});

test("#935 partial delivery proof and unavailable owner retain actionable item", async () => {
	await seed("accepted");
	db.transaction((tx) => {
		db.inbox.claimTerminal(tx, "op-old", 0, "answer");
		db.inbox.claimTerminal(tx, "op-old", 1, "missing");
		db.outbox.create(tx, { deliveryId: "answer", turnId: "op-old", originKey: ORIGIN, payloadJson: "{}" });
		db.outbox.confirm(tx, "answer");
	});
	sealTerminalPlan(db, "op-old");
	new OriginSilentAlerter(db, () => undefined).sweep(NOW);
	expect(receipt()).toMatchObject({
		outcome: "held",
		owner: null,
		intervention:
			"Inspect the original operation and terminal delivery evidence; do not replay without proven non-admission.",
	});
	expect(db.inbox.turnRow("op-old")?.state).toBe("pending");
	const cycle = new RuntimeCycleProjector(db, { queueDepth: 0 }).project(new Date(NOW));
	expect(cycle.inboxReconciliations).toEqual(db.inbox.reconciliationReceipts());
	expect(JSON.stringify(cycle.inboxReconciliations)).not.toContain("private task");
});

test("#935 accepted state without send marker is still ambiguous, never replayed", async () => {
	await seed("accepted", false);
	sweep();
	expect(receipt()).toMatchObject({ outcome: "held", reason: "admission_unknown" });
	expect(db.inbox.pendingOldest(ORIGIN)).toBeUndefined();
});

test("#935 preflight policy rejection is never replayed", async () => {
	await seed("bound", false);
	db.core.metaSet("persona-local-preflight-rejection:op-old", "prompt_too_large");
	sweep();
	expect(receipt()?.outcome).toBe("held");
	expect(db.inbox.turnRow("op-old")?.turn_state).toBe("bound");
});

test("#935 retired epoch is held without redirecting to its replacement", async () => {
	await seed("bound", false);
	db.transaction((tx) => db.bindings.rotateEpoch(tx, ORIGIN));
	sweep();
	expect(receipt()).toMatchObject({ outcome: "held", reason: "ownership_changed" });
	expect(db.inbox.turnRow("op-old")?.turn_epoch).toBe(0);
});

test("#935 private notice ledger failure rolls back item receipt and retries once", async () => {
	await seed("accepted");
	const create = db.outbox.create.bind(db.outbox);
	db.outbox.create = () => {
		throw new Error("disk full");
	};
	expect(() => sweep()).toThrow("disk full");
	expect(db.inbox.reconciliationReceipts()).toHaveLength(0);
	db.outbox.create = create;
	expect(sweep()).toHaveLength(1);
	expect(sweep()).toHaveLength(0);
});

for (const mode of ["cross-origin", "inflight"] as const) {
	test(`#935 ${mode} delivery is not exact confirmed proof`, async () => {
		await seed("accepted");
		db.transaction((tx) => {
			db.inbox.claimTerminal(tx, "op-old", 0, "wrong");
			db.outbox.create(tx, {
				deliveryId: "wrong",
				turnId: "op-old",
				originKey: mode === "cross-origin" ? "discord/channel/other" : ORIGIN,
				payloadJson: "{}",
			});
			if (mode === "cross-origin") db.outbox.confirm(tx, "wrong");
			else db.outbox.markInflight(tx, "wrong");
		});
		sealTerminalPlan(db, "op-old");
		sweep();
		expect(receipt()?.outcome).toBe("held");
		expect(db.inbox.turnRow("op-old")?.state).toBe("pending");
	});
}
