import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { OriginSilentAlerter } from "../src/ops/origin-silent";
import { Store } from "../src/store";

const NOW = Date.parse("2026-12-01T12:00:00Z");
const ORIGIN = "discord/channel/source";
const OWNER = { platform: "discord", kind: "dm", conversationId: "owner", peerId: "owner" } as const;
let home = "";
let db: Store;
afterEach(async () => {
	db?.close();
	if (home) await rm(home, { recursive: true, force: true });
});
async function seed(state: "bound" | "accepted", attempted = true): Promise<void> {
	home = await mkdtemp(join(tmpdir(), "inbox-reconcile-"));
	db = await Store.open(join(home, "gateway.db"));
	db.transaction((tx) => {
		db.inbox.enqueue(tx, {
			messageId: "old",
			originKey: ORIGIN,
			originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "source" }),
			body: "private task",
			receivedAt: "2026-11-01T00:00:00Z",
		});
		db.bindings.bindAtEpoch(tx, ORIGIN, "session", 0);
		db.inbox.bindTurn(tx, { messageId: "old", originKey: ORIGIN, epoch: 0, opRef: "op-old", sessionId: "session" });
		if (attempted) db.inbox.markSendAttempted(tx, "op-old");
		if (state === "accepted") db.inbox.turnAccept(tx, "op-old");
	});
}
function sweep() {
	return new OriginSilentAlerter(db, () => OWNER).sweep(NOW);
}
function receipt() {
	return db.inbox.reconciliationReceipts()[0];
}

test("#935 exact confirmed terminal delivery reconciles accepted item without replay", async () => {
	await seed("accepted");
	db.transaction((tx) => {
		db.inbox.claimTerminal(tx, "op-old", 0, "answer");
		db.outbox.create(tx, { deliveryId: "answer", turnId: "op-old", originKey: ORIGIN, payloadJson: "{}" });
		db.outbox.confirm(tx, "answer");
	});
	sweep();
	expect(db.inbox.turnRow("op-old")?.state).toBe("done");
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
	new OriginSilentAlerter(db, () => undefined).sweep(NOW);
	expect(receipt()).toMatchObject({
		outcome: "held",
		owner: null,
		intervention:
			"Inspect the original operation and terminal delivery evidence; do not replay without proven non-admission.",
	});
	expect(db.inbox.turnRow("op-old")?.state).toBe("pending");
});
