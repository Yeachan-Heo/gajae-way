import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { createHmac } from "node:crypto";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type ChatMessagePayload, type OriginRef, originKey } from "@gajae-gateway/protocol";
import { ACK_TIMEOUT_MS, DeliveryService } from "../src/delivery/delivery";
import { LaneGovernor } from "../src/orchestrator/lane-governor";
import {
	type SessionPrincipal,
	sessionPrincipalToken,
	verifySessionPrincipalToken,
} from "../src/orchestrator/session-principal";
import { WorkLaneManager } from "../src/orchestrator/work-lane";
import { Store } from "../src/store";
import { ANSWER_LIST_MAX_RESPONSE_BYTES, MAX_ANSWER_WORK_LINKS } from "../src/store/groups/answers";
import { ScriptedSessionPort } from "./session-port.fake";

const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "requester" };
const key = originKey(origin);
const cleanups: Array<() => Promise<void>> = [];
function required<T>(value: T | undefined): T {
	if (value === undefined) throw new Error("required test evidence is missing");
	return value;
}
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});
async function fixture(targetOrigin = origin) {
	const key = originKey(targetOrigin);
	const directory = await mkdtemp(join(tmpdir(), "requester-answers-"));
	const cwd = join(directory, "lane");
	await mkdir(cwd);
	let db = await Store.open(join(directory, "gateway.db"));
	let now = Date.now();
	const port = new ScriptedSessionPort({
		onBind: (input) => {
			const id = crypto.randomUUID();
			db.transaction((tx) => db.bindings.bind(tx, input.originKey, id));
			return id;
		},
	});
	const sent: ChatMessagePayload[] = [];
	const options = () => ({
		database: db,
		port,
		lanes: new LaneGovernor({ database: db, sessionPort: port, laneRoot: directory, maxLanes: 4 }),
		gajaewayHome: directory,
		serviceDirectory: join(directory, "service"),
		now: () => now,
		pollMs: 5,
		deliverFallback: (payload: ChatMessagePayload) => {
			expect(db.answers.list(key).some((answer) => answer.deliveryId === payload.deliveryId)).toBe(true);
			sent.push(payload);
		},
	});
	let manager = new WorkLaneManager(options());
	const callerSessionId = crypto.randomUUID();
	db.transaction((tx) => db.bindings.bind(tx, key, callerSessionId));
	const principal: SessionPrincipal = { originKey: key, epoch: 0, sessionId: callerSessionId };
	const accept = (id: string, target = targetOrigin, replyToMessageId?: string) =>
		db.transaction((tx) => {
			const k = originKey(target);
			db.inbox.enqueue(tx, {
				messageId: id,
				originKey: k,
				originRefJson: JSON.stringify(target),
				body: "Please review and answer",
				...(replyToMessageId ? { engagementJson: JSON.stringify({ replyTo: { messageId: replyToMessageId } }) } : {}),
			});
			db.inbox.bindTurn(tx, { messageId: id, originKey: k, epoch: 0, opRef: `turn-${id}`, sessionId: callerSessionId });
			db.inbox.turnAccept(tx, `turn-${id}`);
			db.inbox.turnComplete(tx, `turn-${id}`);
		});
	accept("request-1");
	const start = (requestId: string | undefined = "request-1", name = "review") =>
		manager.start(
			{ name, text: "Review", cwd, callerSessionId, ...(requestId === undefined ? {} : { requestId }) },
			principal,
		);
	const answers = (params: Record<string, unknown> = {}, p: SessionPrincipal | undefined = principal) =>
		manager.answers({ action: "list", callerSessionId, ...params }, p);
	const delivery = (id: string, target = targetOrigin, replyToMessageId?: string, coordinator = true) =>
		db.transaction((tx) =>
			db.outbox.enqueue(tx, {
				...(coordinator ? { coordinatorOriginKey: key } : {}),
				deliveryId: id,
				turnId: `answer-${id}`,
				originKey: originKey(target),
				payloadJson: JSON.stringify({
					origin: target,
					text: "Concise recommendation",
					...(replyToMessageId === undefined ? {} : { replyToMessageId }),
					turnId: `answer-${id}`,
					deliveryId: id,
				}),
			}),
		);
	cleanups.push(async () => {
		await manager.stop();
		db.close();
		await rm(directory, { recursive: true, force: true });
	});
	return {
		get db() {
			return db;
		},
		port,
		start,
		answers,
		delivery,
		accept,
		callerSessionId,
		principal,
		sent,
		cwd,
		get manager() {
			return manager;
		},
		advance: () => {
			now += 16 * 60_000;
		},
		restart: async () => {
			await manager.stop();
			db.close();
			db = await Store.open(join(directory, "gateway.db"));
			manager = new WorkLaneManager(options());
			await manager.recover();
		},
	};
}
async function settled(f: Awaited<ReturnType<typeof fixture>>, opRef: string) {
	for (let i = 0; i < 200 && !f.db.work.workAttemptGet(opRef)?.settledAt; i++) await Bun.sleep(5);
	expect(f.db.work.workAttemptGet(opRef)?.settledAt).toBeTruthy();
}

test("loopback rejects requester obligations before admitting work but allows ordinary work", async () => {
	const f = await fixture({ platform: "loopback", kind: "loopback", conversationId: "loopback" });
	await expect(f.start()).rejects.toThrow("requester answers require a chat adapter");
	expect(f.db.answers.get("request-1")).toBeUndefined();
	expect(f.db.work.laneJobRows()).toHaveLength(0);
	expect(f.port.binds).toHaveLength(0);
	const result = await f.manager.start({
		name: "review",
		text: "Review",
		cwd: f.cwd,
		callerSessionId: f.callerSessionId,
	});
	expect(result.started).toBe(true);
});

for (const mode of ["text", "delivery"] as const) {
	test(`edited Slack channel requests keep their edit ID and resolve via ${mode} in the original thread`, async () => {
		const target: OriginRef = { platform: "slack", kind: "channel", conversationId: "C123" };
		const f = await fixture(target);
		const root = "C123:100.001";
		const edit = `edit:${root}:0123456789abcdef`;
		f.accept(edit);
		await f.start(edit);
		const params = { action: "resolve", requestIds: [edit] };
		if (mode === "text") {
			f.answers({ ...params, text: "Edited request answer" });
			expect(f.sent[0].origin).toEqual({
				platform: "slack",
				kind: "thread",
				conversationId: root,
				parentId: "C123",
			});
		} else {
			f.delivery("reply", target, root);
			f.db.transaction((tx) => f.db.outbox.confirm(tx, "reply"));
			f.answers({ ...params, deliveryId: "reply" });
			expect(f.db.answers.get(edit)?.state).toBe("delivered");
		}
		expect(f.db.answers.get(root)).toBeUndefined();
	});
}

test("Slack DM threaded requests answer the engagement root, not the triggering reply", async () => {
	const dm: OriginRef = { platform: "slack", kind: "dm", conversationId: "D123", peerId: "U123" };
	const f = await fixture(dm);
	f.accept("D123:200.001", dm, "D123:100.001");
	await f.start("D123:200.001");
	f.answers({ action: "resolve", requestIds: ["D123:200.001"], text: "Thread answer" });
	expect(f.sent).toHaveLength(1);
	expect(f.sent[0].origin).toEqual({
		platform: "slack",
		kind: "thread",
		conversationId: "D123:100.001",
		parentId: "D123",
	});
	expect(f.sent[0].replyToMessageId).toBe("D123:100.001");
});

test("Slack top-level DMs stay top-level", async () => {
	const dm: OriginRef = { platform: "slack", kind: "dm", conversationId: "D123", peerId: "U123" };
	const f = await fixture(dm);
	await f.start();
	f.answers({ action: "resolve", requestIds: ["request-1"], text: "DM answer" });
	expect(f.sent[0].origin).toEqual(dm);
	expect(f.sent[0].replyToMessageId).toBeUndefined();
});

for (const kind of ["channel", "dm"] as const) {
	for (const representation of ["thread", "qualified-reply", "bare-reply"] as const) {
		test(`Slack ${kind} answers accept equivalent ${representation} delivery routing`, async () => {
			const target: OriginRef = {
				platform: "slack",
				kind,
				conversationId: "C123",
				...(kind === "dm" ? { peerId: "U123" } : {}),
			};
			const f = await fixture(target);
			f.accept("C123:200.001", target, "C123:100.001");
			await f.start("C123:200.001");
			f.delivery(
				"equivalent",
				representation === "thread"
					? { platform: "slack", kind: "thread", conversationId: "C123:100.001", parentId: "C123" }
					: target,
				representation === "thread" ? undefined : representation === "bare-reply" ? "100.001" : "C123:100.001",
			);
			f.db.transaction((tx) => f.db.outbox.confirm(tx, "equivalent"));
			f.answers({ action: "resolve", requestIds: ["C123:200.001"], deliveryId: "equivalent" });
			expect(f.db.answers.get("C123:200.001")?.state).toBe("delivered");
		});
	}
}

test("Slack answer correlation rejects missing, foreign, malformed and conflicting reply routes", async () => {
	const target: OriginRef = { platform: "slack", kind: "channel", conversationId: "C123" };
	const f = await fixture(target);
	f.accept("C123:100.001", target);
	await f.start("C123:100.001");
	const thread: OriginRef = { platform: "slack", kind: "thread", conversationId: "C123:100.001", parentId: "C123" };
	const cases: Array<[OriginRef, string | undefined]> = [
		[target, undefined],
		[target, "C999:100.001"],
		[target, "C123:200.001"],
		[target, "not-a-message"],
		[thread, "C123:200.001"],
		[thread, "C999:100.001"],
		[{ ...thread, parentId: "C999" }, undefined],
	];
	for (const [index, [deliveryOrigin, reply]] of cases.entries()) {
		const id = `mismatch-${index}`;
		f.delivery(id, deliveryOrigin, reply);
		expect(() => f.answers({ action: "resolve", requestIds: ["C123:100.001"], deliveryId: id })).toThrow();
		expect(f.db.answers.get("C123:100.001")?.deliveryId).toBeNull();
	}
});

test("Slack request admission rejects engagement roots in another conversation", async () => {
	const dm: OriginRef = { platform: "slack", kind: "dm", conversationId: "D123", peerId: "U123" };
	const f = await fixture(dm);
	f.accept("D123:200.001", dm, "D999:100.001");
	await expect(f.start("D123:200.001")).rejects.toThrow();
	expect(f.db.answers.get("D123:200.001")).toBeUndefined();
});

test("silent completion retains the answer and privately recovers without a reminder", async () => {
	const f = await fixture();
	const result = await f.start();
	expect(result.started).toBe(true);
	if (!result.started) return;
	f.port.complete(result.opRef, "[SILENT]");
	await settled(f, result.opRef);
	f.advance();
	await f.manager.recover();
	expect(f.answers().answers[0].state).toBe("open");
	const nudges = f.db.inbox.pendingByOrigin();
	expect(nudges.some((row) => row.origin_key === key)).toBe(true);
	expect(f.db.outbox.rows()).toHaveLength(0);
	const count = f.db.inbox.pendingByOrigin()[0].n;
	f.advance();
	await f.restart();
	expect(f.db.inbox.pendingByOrigin()[0].n).toBe(count);
});

test("parent report admission and unrelated confirmed answer do not close the request", async () => {
	const f = await fixture();
	const result = await f.start();
	if (!result.started) throw new Error("not started");
	f.port.complete(result.opRef, "private review result");
	await settled(f, result.opRef);
	const reportId = required(f.db.work.workAttemptGet(result.opRef)).reportId;
	f.db.transaction((tx) => {
		f.db.inbox.steerIssued(tx, { messageId: reportId, epoch: 0, opRef: "different-turn" });
		f.db.inbox.steerAccepted(tx, { messageId: reportId, epoch: 0, opRef: "different-turn" });
	});
	expect(f.db.inbox.messagePending(reportId)).toBe(false);
	f.delivery("unrelated");
	f.db.transaction((tx) => f.db.outbox.confirm(tx, "unrelated"));
	f.advance();
	await f.manager.recover();
	expect(f.answers().answers[0].state).toBe("open");
	expect(f.db.inbox.pendingOldest(key)?.body).not.toContain("private review result");
});

test("refused worker report fallback stays private while its requester answer is open", async () => {
	const f = await fixture();
	const started = await f.start();
	if (!started.started) throw new Error("not started");
	const runtime = required(f.db.work.workAttemptGet(started.opRef));
	// An occupied inbound id forces the non-silent persona report into fallback.
	f.db.transaction((tx) => {
		f.db.inbox.enqueue(tx, {
			messageId: runtime.reportId,
			originKey: key,
			originRefJson: JSON.stringify(origin),
			body: "occupied report id",
		});
	});
	f.port.complete(started.opRef, "worker prose must stay private");
	await settled(f, started.opRef);
	const settledRuntime = required(f.db.work.workAttemptGet(started.opRef));
	expect(settledRuntime.decision).toBe("fallback");
	expect(f.sent).toHaveLength(0);
	expect(f.db.outbox.rows()).toHaveLength(0);
	expect(f.answers().answers[0]).toMatchObject({ state: "open", deliveryId: null });
	expect(settledRuntime.output.excerpt).toContain("worker prose must stay private");
	f.answers({ action: "resolve", requestIds: ["request-1"], text: "Coordinator answer" });
	expect(f.sent).toHaveLength(1);
	expect(f.sent[0].text).toBe("Coordinator answer");
	const id = required(f.sent[0].deliveryId);
	f.db.transaction((tx) => f.db.outbox.confirm(tx, id));
	f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: id });
	expect(f.answers().answers[0].state).toBe("delivered");
});

test("a pruned but unsettled work link still suppresses worker fallback while its parent is held", async () => {
	const f = await fixture();
	const started = await f.start();
	if (!started.started) throw new Error("not started");
	const runtime = required(f.db.work.workAttemptGet(started.opRef));
	for (let i = 0; i < MAX_ANSWER_WORK_LINKS; i++)
		f.db.transaction((tx) =>
			f.db.answers.admit(
				tx,
				"request-1",
				key,
				started.jobId,
				`extra-op-${String(i).padStart(3, "0")}`,
				runtime.startedAt,
			),
		);
	expect(required(f.db.answers.get("request-1")).work.some((link) => link.opRef === started.opRef)).toBe(false);
	f.db.transaction((tx) => {
		f.db.inbox.enqueue(tx, {
			messageId: runtime.reportId,
			originKey: key,
			originRefJson: JSON.stringify(origin),
			body: "occupied report id",
		});
	});
	f.port.complete(started.opRef, "pruned attempt prose must stay private");
	await settled(f, started.opRef);
	const settledRuntime = required(f.db.work.workAttemptGet(started.opRef));
	expect(settledRuntime.decision).toBe("fallback");
	expect(f.sent).toHaveLength(0);
	expect(f.db.outbox.rows()).toHaveLength(0);
	expect(f.answers().answers[0]).toMatchObject({ state: "open", deliveryId: null });
});

test("confirmed same-route worker fallback lacks coordinator provenance", async () => {
	const f = await fixture();
	await f.start();
	f.delivery("fallback", origin, undefined, false);
	f.db.transaction((tx) => f.db.outbox.confirm(tx, "fallback"));
	await f.restart();
	expect(() => f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: "fallback" })).toThrow(
		"non-coordinator",
	);
	expect(f.db.answers.get("request-1")).toMatchObject({ state: "open", deliveryId: null });
});

test("expired pending answers direct retries to operator redelivery without resending", async () => {
	const f = await fixture();
	await f.start();
	const params = { action: "resolve", requestIds: ["request-1"], text: "The answer" };
	f.answers(params);
	const id = required(f.sent[0].deliveryId);
	f.db.transaction((tx) => f.db.outbox.expireStale(tx, 1000, Date.now() + 60000));
	expect(() => f.answers(params)).toThrow(`gajaeway ops redeliver ${id}`);
	expect(() => f.answers({ ...params, text: "Revised answer" })).toThrow(`gajaeway ops redeliver ${id}`);
	expect(() => f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: id })).toThrow("ops redeliver");
	expect(f.db.answers.get("request-1")).toMatchObject({ state: "open", deliveryId: id });
	expect(f.sent).toHaveLength(1);
});

test("only explicitly correlated confirmed delivery closes; restart does not resend", async () => {
	const f = await fixture();
	await f.start();
	f.delivery("answer");
	f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: "answer" });
	expect(f.answers().answers[0].state).toBe("open");
	f.db.transaction((tx) => f.db.outbox.confirm(tx, "answer"));
	await f.restart();
	expect(f.answers().answers[0].state).toBe("delivered");
	expect(f.db.outbox.rows()).toHaveLength(1);
	expect(f.answers().answers[0].acknowledgedAt).toBeNull();
});

test("a confirmed coordinator reply supersedes a pending unattempted requester answer", async () => {
	const f = await fixture();
	await f.start();
	f.answers({ action: "resolve", requestIds: ["request-1"], text: "Queued answer" });
	const queuedId = required(f.sent[0].deliveryId);
	expect(f.db.outbox.get(queuedId)?.state).toBe("pending");
	f.delivery("gw-t-confirmed");
	f.db.transaction((tx) => f.db.outbox.confirm(tx, "gw-t-confirmed"));
	const resolved = f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: "gw-t-confirmed" });
	expect(resolved.answers[0]).toMatchObject({ state: "delivered", deliveryId: "gw-t-confirmed" });
	expect(f.db.outbox.get(queuedId)?.state).toBe("expired");
	expect(f.sent).toHaveLength(1);
});

test("a confirmed coordinator reply supersedes a safely expired pending requester answer", async () => {
	const f = await fixture();
	await f.start();
	f.answers({ action: "resolve", requestIds: ["request-1"], text: "Queued answer" });
	const queuedId = required(f.sent[0].deliveryId);
	f.db.transaction((tx) => f.db.outbox.expireStale(tx, 1000, Date.now() + 60000));
	expect(f.db.outbox.get(queuedId)?.state).toBe("expired");
	f.delivery("gw-t-confirmed");
	f.db.transaction((tx) => f.db.outbox.confirm(tx, "gw-t-confirmed"));
	const resolved = f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: "gw-t-confirmed" });
	expect(resolved.answers[0]).toMatchObject({ state: "delivered", deliveryId: "gw-t-confirmed" });
	expect(f.db.outbox.get(queuedId)?.state).toBe("expired");
});

test("confirmed supersession re-homes every request sharing the replaced delivery", async () => {
	const f = await fixture();
	f.accept("request-2");
	await f.start();
	await f.start("request-2", "second");
	f.answers({ action: "resolve", requestIds: ["request-1", "request-2"], text: "Queued shared answer" });
	const sharedId = required(f.sent[0].deliveryId);
	expect(f.db.answers.get("request-1")).toMatchObject({ state: "open", deliveryId: sharedId });
	expect(f.db.answers.get("request-2")).toMatchObject({ state: "open", deliveryId: sharedId });
	f.delivery("gw-t-replacement");
	f.db.transaction((tx) => f.db.outbox.confirm(tx, "gw-t-replacement"));
	const resolved = f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: "gw-t-replacement" });
	expect(resolved.answers).toEqual(
		expect.arrayContaining([
			expect.objectContaining({ requestId: "request-1", state: "delivered", deliveryId: "gw-t-replacement" }),
			expect.objectContaining({ requestId: "request-2", state: "delivered", deliveryId: "gw-t-replacement" }),
		]),
	);
	expect(f.db.outbox.get(sharedId)?.state).toBe("expired");
	expect(
		f.db.outbox.listUndelivered(86400_000, Date.now() + 3600_000, true).map((row) => row.deliveryId),
	).not.toContain(sharedId);
});

test("an inflight requester answer with zero attempts stays ambiguous and is not superseded", async () => {
	const f = await fixture();
	await f.start();
	f.answers({ action: "resolve", requestIds: ["request-1"], text: "Answer in flight" });
	const inflightId = required(f.sent[0].deliveryId);
	f.db.transaction((tx) => f.db.outbox.markInflight(tx, inflightId));
	expect(f.db.outbox.get(inflightId)).toMatchObject({ state: "inflight", attempts: 0 });
	f.delivery("gw-t-confirmed");
	f.db.transaction((tx) => f.db.outbox.confirm(tx, "gw-t-confirmed"));
	expect(() => f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: "gw-t-confirmed" })).toThrow(
		"already has a correlated delivery",
	);
	expect(f.db.answers.get("request-1")).toMatchObject({
		state: "open",
		deliveryId: inflightId,
		blocker: "delivery_unconfirmed",
	});
	expect(f.db.outbox.get(inflightId)?.state).toBe("inflight");
});

test("a confirmed same-route delivery resolves an ack-timeout-expired requester answer without replay", async () => {
	const f = await fixture();
	await f.start();
	f.answers({ action: "resolve", requestIds: ["request-1"], text: "Answer handed off" });
	const id = required(f.sent[0].deliveryId);
	f.db.transaction((tx) => f.db.outbox.markInflight(tx, id));
	f.db.transaction((tx) => f.db.outbox.expireStale(tx, 1000, Date.now() + ACK_TIMEOUT_MS + 1_000));
	expect(f.db.outbox.get(id)).toMatchObject({ state: "expired", attempts: 0 });
	expect(required(f.db.outbox.rows().find((row) => row.delivery_id === id)).handed_off).toBe(1);
	expect(f.db.transaction((tx) => f.db.outbox.confirm(tx, id))).toBe("already_terminal");

	// Automatic retries remain blocked while the expired correlation is ambiguous.
	expect(() => f.answers({ action: "resolve", requestIds: ["request-1"], text: "Retry answer" })).toThrow(
		`gajaeway ops redeliver ${id}`,
	);
	expect(f.db.answers.get("request-1")).toMatchObject({ state: "open", deliveryId: id });
	f.delivery("gw-t-unconfirmed");
	expect(() => f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: "gw-t-unconfirmed" })).toThrow(
		`gajaeway ops redeliver ${id}`,
	);

	// A separately confirmed same-route answer settles the obligation.
	f.delivery("gw-t-confirmed");
	f.db.transaction((tx) => f.db.outbox.confirm(tx, "gw-t-confirmed"));
	const resolved = f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: "gw-t-confirmed" });
	expect(resolved.answers[0]).toMatchObject({ state: "delivered", deliveryId: "gw-t-confirmed" });
	expect(f.db.answers.get("request-1")).toMatchObject({ state: "delivered", deliveryId: "gw-t-confirmed" });

	// The expired row stays terminal evidence and is never replayed automatically.
	expect(f.db.outbox.get(id)).toMatchObject({ state: "expired", attempts: 0 });
	expect(
		f.db.outbox.listUndelivered(86400_000, Date.now() + 3600_000, true).map((row) => row.deliveryId),
	).not.toContain(id);
	expect(f.sent).toHaveLength(1);
	f.advance();
	await f.restart();
	expect(f.db.outbox.get(id)?.state).toBe("expired");
	expect(f.sent).toHaveLength(1);
	expect(f.db.answers.get("request-1")).toMatchObject({ state: "delivered", deliveryId: "gw-t-confirmed" });
});

test("a linked inflight requester answer expires after a full ack window from handoff, not creation", async () => {
	const f = await fixture();
	await f.start();
	// Base-persisted pending row: enqueued long before the upgraded adapter could hand it off.
	const created = Date.now() - 2 * 60 * 60_000;
	const id = "requester-answer-base-pending";
	f.db.transaction((tx) =>
		f.db.outbox.enqueue(
			tx,
			{
				deliveryId: id,
				turnId: id,
				originKey: key,
				coordinatorOriginKey: key,
				payloadJson: JSON.stringify({ origin, text: "Base-persisted answer", turnId: id, deliveryId: id }),
			},
			created,
		),
	);
	const answer = required(f.db.answers.get("request-1"));
	f.db.transaction((tx) =>
		f.db.answers.put(tx, {
			...answer,
			deliveryId: id,
			blocker: "delivery_unconfirmed",
			nextAction: "reconcile_delivery",
		}),
	);
	const delivery = new DeliveryService(f.db);
	const handoff = Date.now();
	delivery.markInflight(id);
	const early = delivery.sweep(handoff + ACK_TIMEOUT_MS - 5_000, false, false);
	expect(early.expired.map((row) => row.deliveryId)).not.toContain(id);
	expect(delivery.get(id)?.state).toBe("inflight");
	const late = delivery.sweep(handoff + ACK_TIMEOUT_MS + 5_000, false, false);
	expect(late.expired.map((row) => row.deliveryId)).toContain(id);
	expect(delivery.get(id)?.state).toBe("expired");
});

test("replay suppression of a legacy silent requester answer releases the open obligation for a corrected resolve", async () => {
	const f = await fixture();
	await f.start();
	const answer = required(f.db.answers.get("request-1"));
	const legacyId = "requester-answer-base-silent";
	f.db.transaction((tx) => {
		f.db.outbox.enqueue(tx, {
			deliveryId: legacyId,
			turnId: legacyId,
			originKey: key,
			coordinatorOriginKey: key,
			payloadJson: JSON.stringify({
				origin,
				text: "[SILENT] private prose",
				turnId: legacyId,
				deliveryId: legacyId,
			}),
		});
		f.db.answers.put(tx, {
			...answer,
			deliveryId: legacyId,
			blocker: "delivery_unconfirmed",
			nextAction: "reconcile_delivery",
		});
	});
	const delivery = new DeliveryService(f.db);
	// Sweep after the delivery freshness TTL so revalidation runs before age expiry.
	const sweep = delivery.sweep(Date.now() + 25 * 60 * 60 * 1000, false, true);
	expect(sweep.payloads).toHaveLength(0);
	expect(f.db.outbox.get(legacyId)?.state).toBe("expired");
	expect(f.db.answers.get("request-1")).toMatchObject({
		state: "open",
		deliveryId: null,
		blocker: "answer_unverified",
		nextAction: "retrieve_result_or_blocker",
	});
	const resolved = f.answers({ action: "resolve", requestIds: ["request-1"], text: "Corrected answer" });
	const corrected = resolved.answers.find((row) => row.requestId === "request-1");
	if (!corrected?.deliveryId) throw new Error("corrected answer delivery is missing");
	const correctedId = corrected.deliveryId;
	expect(correctedId).not.toBe(legacyId);
	expect(f.sent).toHaveLength(1);
	expect(f.sent[0]).toMatchObject({ deliveryId: correctedId, text: "Corrected answer" });
	f.db.transaction((tx) => f.db.outbox.confirm(tx, correctedId));
	f.db.transaction((tx) => f.db.answers.reconcileConfirmed(tx));
	expect(f.db.answers.get("request-1")).toMatchObject({ state: "delivered", deliveryId: correctedId });
});

test("ACK-timeout expiry of a legacy silent inflight requester answer keeps the open obligation linked", async () => {
	const f = await fixture();
	await f.start();
	const answer = required(f.db.answers.get("request-1"));
	const legacyId = "requester-answer-base-ack-silent";
	f.db.transaction((tx) => {
		f.db.outbox.enqueue(tx, {
			deliveryId: legacyId,
			turnId: legacyId,
			originKey: key,
			coordinatorOriginKey: key,
			payloadJson: JSON.stringify({
				origin,
				text: "[SILENT] private prose",
				turnId: legacyId,
				deliveryId: legacyId,
			}),
		});
		f.db.answers.put(tx, {
			...answer,
			deliveryId: legacyId,
			blocker: "delivery_unconfirmed",
			nextAction: "reconcile_delivery",
		});
	});
	const delivery = new DeliveryService(f.db);
	delivery.markInflight(legacyId);
	const sweep = delivery.sweep(Date.now() + ACK_TIMEOUT_MS + 5_000, false, false);
	expect(sweep.payloads).toHaveLength(0);
	expect(f.db.outbox.get(legacyId)?.state).toBe("expired");
	// markInflight proves an adapter may already have received the payload, so
	// the obligation stays linked instead of being released to a new delivery.
	expect(f.db.answers.get("request-1")).toMatchObject({
		state: "open",
		deliveryId: legacyId,
		blocker: "delivery_unconfirmed",
		nextAction: "reconcile_delivery",
	});
});

test("suppressing a legacy silent requester answer with a handoff fence keeps the obligation linked", async () => {
	const f = await fixture();
	await f.start();
	const answer = required(f.db.answers.get("request-1"));
	const legacyId = "requester-answer-base-handed-off-silent";
	f.db.transaction((tx) => {
		f.db.outbox.enqueue(tx, {
			deliveryId: legacyId,
			turnId: legacyId,
			originKey: key,
			coordinatorOriginKey: key,
			payloadJson: JSON.stringify({
				origin,
				text: "[SILENT] private prose",
				turnId: legacyId,
				deliveryId: legacyId,
			}),
		});
		f.db.answers.put(tx, {
			...answer,
			deliveryId: legacyId,
			blocker: "delivery_unconfirmed",
			nextAction: "reconcile_delivery",
		});
	});
	const sql = new Database(join(f.cwd, "..", "gateway.db"));
	try {
		sql.run("UPDATE deliveries SET handed_off = 1 WHERE delivery_id = ?", [legacyId]);
	} finally {
		sql.close();
	}
	const delivery = new DeliveryService(f.db);
	const sweep = delivery.sweep(Date.now() + 25 * 60 * 60 * 1000, false, true);
	expect(sweep.payloads).toHaveLength(0);
	expect(f.db.outbox.get(legacyId)?.state).toBe("expired");
	expect(f.db.answers.get("request-1")).toMatchObject({
		state: "open",
		deliveryId: legacyId,
		blocker: "delivery_unconfirmed",
		nextAction: "reconcile_delivery",
	});
});

test("same-text retry of a base-era mixed requester answer preserves its durable delivery ID across upgrade", async () => {
	const f = await fixture();
	await f.start();
	const rawText = "[SILENT] internal note\n[BREAK]\nvisible answer";
	const hmacKey = "11".repeat(32);
	const legacyId = `requester-answer-${createHmac("sha256", hmacKey)
		.update(JSON.stringify([key, ["request-1"], rawText]))
		.digest("hex")}`;
	const answer = required(f.db.answers.get("request-1"));
	f.db.core.metaSet("requester-answer-hmac-key", hmacKey);
	f.db.transaction((tx) => {
		f.db.outbox.enqueue(tx, {
			deliveryId: legacyId,
			turnId: legacyId,
			originKey: key,
			coordinatorOriginKey: key,
			payloadJson: JSON.stringify({
				deliveryId: legacyId,
				turnId: legacyId,
				origin,
				role: "assistant",
				text: rawText,
				final: true,
			}),
		});
		f.db.answers.put(tx, {
			...answer,
			deliveryId: legacyId,
			blocker: "delivery_unconfirmed",
			nextAction: "reconcile_delivery",
		});
	});
	await f.restart();
	// Retry before startup sweep rewrites the legacy payload: preserves legacyId without duplicating outbox rows.
	const beforeSweep = f.answers({ action: "resolve", requestIds: ["request-1"], text: rawText });
	expect(beforeSweep.answers.find((row) => row.requestId === "request-1")).toMatchObject({
		state: "open",
		deliveryId: legacyId,
	});
	expect(f.db.outbox.rows().map((row) => row.delivery_id)).toEqual([legacyId]);
	expect(f.sent).toHaveLength(0);
	// Startup sweep sanitizes the pending payload in place while keeping the same legacyId.
	const sweep = new DeliveryService(f.db).sweep(Date.now() + 1_000, false, true);
	expect(sweep.payloads).toHaveLength(1);
	expect(sweep.payloads[0]).toMatchObject({ deliveryId: legacyId, text: "visible answer" });
	// Retry after sweep still preserves legacyId and stays idempotent.
	const afterSweep = f.answers({ action: "resolve", requestIds: ["request-1"], text: rawText });
	expect(afterSweep.answers.find((row) => row.requestId === "request-1")).toMatchObject({
		state: "open",
		deliveryId: legacyId,
	});
	expect(f.db.outbox.rows().map((row) => row.delivery_id)).toEqual([legacyId]);
	expect(f.sent).toHaveLength(0);
	// Confirm + retain outbox row, then restart and retry the same raw text: must stay idempotent without resending.
	f.db.transaction((tx) => f.db.outbox.confirm(tx, legacyId));
	const future = new Date(Date.now() + 90 * 86400_000);
	f.db.sweep(future);
	expect(f.db.outbox.get(legacyId)).toBeUndefined();
	expect(f.db.answers.get("request-1")).toMatchObject({ state: "delivered", deliveryId: legacyId });
	await f.restart();
	const afterRetention = f.answers({ action: "resolve", requestIds: ["request-1"], text: rawText });
	expect(afterRetention.answers.find((row) => row.requestId === "request-1")).toMatchObject({
		state: "delivered",
		deliveryId: legacyId,
	});
	expect(f.db.outbox.rows()).toHaveLength(0);
	expect(f.sent).toHaveLength(0);
});

test("ambiguous correlated delivery stays open and is not blindly retried", async () => {
	const f = await fixture();
	await f.start();
	f.delivery("ambiguous");
	f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: "ambiguous" });
	f.db.transaction((tx) => f.db.outbox.fail(tx, "ambiguous", true));
	f.advance();
	await f.restart();
	expect(f.answers().answers[0].state).toBe("open");
	expect(f.db.outbox.listUndelivered(86400_000, Date.now() + 3600_000, true)).toHaveLength(0);
	expect(f.db.outbox.rows()).toHaveLength(1);
});

test("foreign and unknown request IDs are rejected before any worker admission", async () => {
	const f = await fixture();
	f.accept("foreign", { ...origin, conversationId: "private-other" });
	await expect(f.start("foreign")).rejects.toThrow();
	await expect(f.start("unknown")).rejects.toThrow();
	expect(f.port.binds).toHaveLength(0);
	expect(f.db.work.laneJobRows()).toHaveLength(0);
	expect((await f.start()).started).toBe(true);
});

test("routine work creates no unsolicited answer obligation", async () => {
	const f = await fixture();
	await f.manager.start({ name: "background", text: "Routine", cwd: tmpdir(), callerSessionId: f.callerSessionId });
	expect(f.answers().answers).toHaveLength(0);
});

test("one explicit answer resolves multiple requests but never crosses conversations", async () => {
	const f = await fixture();
	f.accept("request-2");
	await f.start();
	await f.start("request-2", "second");
	f.delivery("foreign", { ...origin, conversationId: "other" });
	expect(() => f.answers({ action: "resolve", requestIds: ["request-1"], deliveryId: "foreign" })).toThrow();
	f.delivery("combined");
	f.db.transaction((tx) => f.db.outbox.confirm(tx, "combined"));
	f.answers({ action: "resolve", requestIds: ["request-1", "request-2"], deliveryId: "combined" });
	expect(f.answers().answers.map((row) => row.state)).toEqual(["delivered", "delivered"]);
	await expect(f.start("request-1", "closed")).rejects.toThrow();
});

test("authority cutover refuses to quarantine unresolved requester answers", async () => {
	const f = await fixture();
	await f.start();
	expect(() =>
		f.db.transaction((tx) =>
			f.db.bindings.cutoverBrokerAuthority(tx, {
				expectedAuthority: null,
				targetAuthority: { canonicalAgentDir: "/tmp/new-agent", identity: "new-broker" },
				disposition: "quarantine",
				evidence: "operator authorized quarantine",
			}),
		),
	).toThrow("resolve open requester answers");
	expect(f.db.answers.quarantined("request-1")).toBe(false);
	f.answers({ action: "resolve", requestIds: ["request-1"], text: "done" });
	expect(f.sent).toHaveLength(1);
});

test("text resolution links atomically before broadcast and retries never duplicate", async () => {
	const f = await fixture();
	await f.start();
	const params = { action: "resolve", requestIds: ["request-1"], text: "Reviewed: use the simpler option." };
	f.answers(params);
	f.answers(params);
	expect(f.sent).toHaveLength(1);
	expect(f.db.outbox.rows()).toHaveLength(1);
	const id = required(f.sent[0].deliveryId);
	const other = await fixture();
	await other.start();
	other.answers(params);
	expect(required(other.sent[0].deliveryId)).not.toBe(id);
	f.db.transaction((tx) => f.db.outbox.markInflight(tx, id));
	expect(f.db.outbox.listUndelivered(86400_000, Date.now() + 3600_000, true)).toHaveLength(0);
	await f.restart();
	f.answers(params);
	expect(f.sent).toHaveLength(1);
	f.db.transaction((tx) => f.db.outbox.confirm(tx, id));
	await f.restart();
	f.answers(params);
	expect(f.answers().answers[0].state).toBe("delivered");
	expect(f.sent).toHaveLength(1);
	expect(() => f.answers({ ...params, text: "different answer" })).toThrow();
	expect(f.db.outbox.rows()).toHaveLength(1);
});

test("mixed-owner text resolution and unknown IDs roll back the entire send", async () => {
	const f = await fixture();
	await f.start();
	const other = { ...origin, conversationId: "other" };
	const otherCaller = crypto.randomUUID();
	f.db.transaction((tx) => f.db.bindings.bind(tx, originKey(other), otherCaller));
	f.accept("foreign", other);
	const otherPrincipal: SessionPrincipal = { originKey: originKey(other), epoch: 0, sessionId: otherCaller };
	await f.manager.start(
		{
			name: "foreign-work",
			text: "private",
			cwd: f.cwd,
			callerSessionId: otherCaller,
			requestId: "foreign",
		},
		otherPrincipal,
	);
	for (const requestIds of [
		["request-1", "foreign"],
		["request-1", "missing"],
	]) {
		expect(() => f.answers({ action: "resolve", requestIds, text: "No leak" })).toThrow();
	}
	expect(f.sent).toHaveLength(0);
	expect(f.db.outbox.rows()).toHaveLength(0);
	expect(f.answers().answers[0].deliveryId).toBeNull();
});

test("requester answer drops silent [BREAK] parts and keeps the speakable part", async () => {
	const f = await fixture();
	const started = await f.start();
	if (!started.started) throw new Error("not started");
	expect(() =>
		f.answers({
			action: "resolve",
			requestIds: ["request-1"],
			text: "[SILENT] internal note\n[BREAK]\n[SILENT] second silent part",
		}),
	).toThrow();
	expect(f.sent).toHaveLength(0);
	f.answers({
		action: "resolve",
		requestIds: ["request-1"],
		text: "[SILENT] internal note\n[BREAK]\nvisible requester answer",
	});
	expect(f.sent).toHaveLength(1);
	expect(f.sent[0]?.text).toBe("visible requester answer");
	expect(f.db.answers.get("request-1")?.deliveryId).toBe(f.sent[0]?.deliveryId);

	const longHidden = await fixture();
	const longStarted = await longHidden.start();
	if (!longStarted.started) throw new Error("not started");
	longHidden.answers({
		action: "resolve",
		requestIds: ["request-1"],
		text: `[SILENT] ${"x".repeat(16010)}\n[BREAK]\nshort visible answer`,
	});
	expect(longHidden.sent).toHaveLength(1);
	expect(longHidden.sent[0]?.text).toBe("short visible answer");

	const oversized = await fixture();
	const oversizedStarted = await oversized.start();
	if (!oversizedStarted.started) throw new Error("not started");
	expect(() =>
		oversized.answers({
			action: "resolve",
			requestIds: ["request-1"],
			text: "visible".repeat(2300),
		}),
	).toThrow();
	expect(oversized.sent).toHaveLength(0);
});

test("requester answer keeps the MEDIA path of a silent part, as an ordinary reply does", async () => {
	for (const [text, expected] of [
		[
			"[SILENT] note\nMEDIA:/absolute/report.txt\n[BREAK]\nvisible answer",
			"visible answer\nMEDIA:/absolute/report.txt",
		],
		["[SILENT] note\nMEDIA:/absolute/report.txt", "MEDIA:/absolute/report.txt"],
	] as const) {
		const f = await fixture();
		await f.start();
		f.answers({ action: "resolve", requestIds: ["request-1"], text });
		expect(f.sent.map((payload) => payload.text)).toEqual([expected]);
	}
});

test("journal repair retains ambiguous answer correlation and text retry without resending", async () => {
	const f = await fixture();
	await f.start();
	const params = { action: "resolve", requestIds: ["request-1"] };
	f.answers({ ...params, text: "The answer" });
	const id = required(f.sent[0].deliveryId);
	f.db.transaction((tx) => f.db.outbox.fail(tx, id, true));
	const raw = new Database(join(f.cwd, "..", "gateway.db"));
	try {
		raw.query("DELETE FROM deliveries WHERE delivery_id = ?").run(id);
	} finally {
		raw.close();
	}
	expect(f.db.outbox.get(id)).toBeUndefined();
	f.db.replayJournal();
	expect(f.db.outbox.get(id)?.state).toBe("failed_ambiguous");
	expect(f.answers({ ...params, deliveryId: id }).answers[0].state).toBe("open");
	expect(f.answers({ ...params, text: "The answer" }).answers[0].deliveryId).toBe(id);
	expect(f.sent).toHaveLength(1);
});

test("unlinked ambiguous output retains normal retries while linked output is reconciled", async () => {
	const f = await fixture();
	await f.start();
	f.answers({ action: "resolve", requestIds: ["request-1"], text: "The answer" });
	const linked = required(f.sent[0].deliveryId);
	f.delivery("unlinked");
	f.db.transaction((tx) => {
		f.db.outbox.fail(tx, linked, true);
		f.db.outbox.fail(tx, "unlinked", true);
	});
	expect(f.db.outbox.listUndelivered(86400_000, Date.now() + 3600_000, true).map((row) => row.deliveryId)).toEqual([
		"unlinked",
	]);
	await f.restart();
	expect(f.answers().answers[0].state).toBe("open");
	expect(f.sent).toHaveLength(1);
});

test("requester obligation survives worker replacement and missing coordinator retains no_target", async () => {
	const f = await fixture();
	const first = await f.start();
	if (!first.started) throw new Error("not started");
	f.port.complete(first.opRef, "[SILENT]");
	await settled(f, first.opRef);
	const next = await f.start("request-1", "replacement");
	expect(next.started).toBe(true);
	expect(f.answers().answers).toHaveLength(1);
	expect(f.answers().answers[0].work).toHaveLength(2);
	f.db.transaction((tx) => f.db.bindings.bind(tx, key, ""));
	f.advance();
	await f.restart();
	expect(f.db.answers.get("request-1")?.blocker).toBe("no_target");
	expect(f.db.answers.get("request-1")?.nextAction).toBe("restore_owner");
	expect(f.db.outbox.rows()).toHaveLength(0);
});

test("overdue backlogs carry over the 50-row cap and only consumed nudges get another recovery cycle", async () => {
	const f = await fixture();
	const start = await f.start();
	if (!start.started) throw new Error("not started");
	const attempt = required(f.db.work.workAttemptGet(start.opRef));
	for (let i = 0; i < 51; i++) {
		const id = `backlog-${String(i).padStart(2, "0")}`;
		f.accept(id);
		f.db.transaction((tx) => f.db.answers.admit(tx, id, key, start.jobId, start.opRef, attempt.startedAt));
	}
	const deadline = required(f.db.answers.get("backlog-00")).nextCheckAt;
	await f.restart();
	expect(f.db.answers.get("backlog-00")?.nextCheckAt).toBe(deadline);
	expect(f.db.inbox.pendingByOrigin()).toHaveLength(0);
	f.advance();
	await f.manager.recover();
	expect(f.db.answers.list(key).filter((row) => row.recoverySequence === 1)).toHaveLength(50);
	expect(f.db.answers.get("backlog-49")?.recoverySequence).toBe(1);
	expect(f.db.answers.get("backlog-50")?.recoverySequence).toBe(0);
	expect(f.db.answers.get("request-1")?.recoverySequence).toBe(0);
	await f.manager.recover();
	expect(f.db.answers.list(key).filter((row) => row.recoverySequence === 1)).toHaveLength(52);
	await f.manager.recover();
	expect(f.db.inbox.pendingByOrigin()[0].n).toBe(52);
	const recovered = required(f.db.answers.get("backlog-00"));
	const nudgeId = f.db.answers.nudgeId({ ...recovered, recoverySequence: 0 });
	f.db.transaction((tx) => f.db.inbox.steerAccepted(tx, { messageId: nudgeId, epoch: 0, opRef: "consume-nudge" }));
	f.advance();
	await f.manager.recover();
	expect(f.db.answers.get("backlog-00")?.recoverySequence).toBe(2);
	expect(f.db.answers.list(key).filter((row) => row.recoverySequence === 2)).toHaveLength(1);
	const nextDeadline = required(f.db.answers.get("backlog-00")).nextCheckAt;
	await f.restart();
	expect(f.db.answers.get("backlog-00")?.nextCheckAt).toBe(nextDeadline);
	expect(f.db.answers.get("backlog-00")?.recoverySequence).toBe(2);
	expect(f.db.inbox.pendingByOrigin()[0].n).toBe(52);
});

test("answer and admission writes roll back together on attempt preparation failure", async () => {
	const f = await fixture();
	const prepare = f.db.work.workAttemptPrepare;
	f.db.work.workAttemptPrepare = () => {
		throw new Error("injected preparation failure");
	};
	await expect(f.start()).rejects.toThrow("injected preparation failure");
	f.db.work.workAttemptPrepare = prepare;
	expect(f.db.answers.get("request-1")).toBeUndefined();
	expect(f.port.sends).toHaveLength(0);
});

test("retention preserves unresolved request evidence and late confirmations without replaying retained answers", async () => {
	const f = await fixture();
	await f.start();
	const params = { action: "resolve", requestIds: ["request-1"], text: "Concise answer" };
	f.answers(params);
	const id = required(f.sent[0].deliveryId);
	f.db.transaction((tx) => f.db.outbox.fail(tx, id, true));
	const future = new Date(Date.now() + 90 * 86400_000);
	f.db.transaction((tx) => f.db.outbox.expireStale(tx, 86400_000, future.getTime()));
	f.db.sweep(future);
	expect(f.db.outbox.get(id)?.state).toBe("failed_ambiguous");
	expect(f.db.inbox.messageExists("request-1")).toBe(true);
	f.db.transaction((tx) => f.db.outbox.confirm(tx, id));
	f.db.sweep(future);
	expect(f.db.outbox.get(id)).toBeUndefined();
	expect(f.db.answers.get("request-1")?.state).toBe("delivered");
	await f.restart();
	f.answers(params);
	expect(f.sent).toHaveLength(1);
	expect(f.db.outbox.rows()).toHaveLength(0);
});

test("requester answer authorization requires an authenticated session principal", async () => {
	const f = await fixture();
	await f.start();
	expect(() => f.manager.answers({ action: "list", callerSessionId: f.callerSessionId })).toThrow(
		"authenticated session connection",
	);
	expect(() => f.answers({ action: "list", callerSessionId: "spoofed-session" })).toThrow("authenticated conversation");
	expect(() => f.answers({ action: "list" }, { ...f.principal, epoch: f.principal.epoch + 1 })).toThrow(
		"no longer bound",
	);
	const other: OriginRef = { ...origin, conversationId: "other" };
	const otherKey = originKey(other);
	const otherCaller = crypto.randomUUID();
	f.db.transaction((tx) => f.db.bindings.bind(tx, otherKey, otherCaller));
	const otherPrincipal: SessionPrincipal = { originKey: otherKey, epoch: 0, sessionId: otherCaller };
	expect(() =>
		f.answers(
			{ action: "resolve", callerSessionId: undefined, requestIds: ["request-1"], text: "spoofed answer" },
			otherPrincipal,
		),
	).toThrow("request is not owned by caller");
	expect(f.sent).toHaveLength(0);
	expect(f.db.answers.get("request-1")?.deliveryId).toBeNull();
	expect(f.answers({ action: "list", callerSessionId: undefined }).answers[0].requestId).toBe("request-1");
	await expect(
		f.manager.start({
			name: "forged",
			text: "Review",
			cwd: f.cwd,
			requestId: "request-1",
			callerSessionId: f.callerSessionId,
		}),
	).rejects.toThrow("authenticated session connection");
});

test("request-bearing start without callerSessionId routes from the authenticated principal", async () => {
	const f = await fixture();
	const result = await f.manager.start(
		{ name: "review", text: "Review", cwd: f.cwd, requestId: "request-1" },
		f.principal,
	);
	expect(result.started).toBe(true);
	expect(f.db.answers.get("request-1")).toBeDefined();
	expect(f.db.work.laneJobRows()).toHaveLength(1);
});

test("session principal tokens bind to the current durable epoch", async () => {
	const f = await fixture();
	const token = sessionPrincipalToken(f.db, key, 0);
	expect(verifySessionPrincipalToken(f.db, token)).toEqual(f.principal);
	expect(verifySessionPrincipalToken(f.db, `${token}tampered`)).toBeUndefined();
	f.db.transaction((tx) => f.db.bindings.rotateEpoch(tx, key));
	expect(verifySessionPrincipalToken(f.db, token)).toBeUndefined();
});

test("accumulated work links and answer pages stay within the protocol frame budget", async () => {
	const f = await fixture();
	const start = await f.start();
	if (!start.started) throw new Error("not started");
	const attempt = required(f.db.work.workAttemptGet(start.opRef));
	for (let i = 0; i < MAX_ANSWER_WORK_LINKS + 5; i++) {
		f.db.transaction((tx) =>
			f.db.answers.admit(
				tx,
				"request-1",
				key,
				start.jobId,
				`extra-op-${String(i).padStart(3, "0")}`,
				attempt.startedAt,
			),
		);
	}
	const bounded = required(f.db.answers.get("request-1"));
	expect(bounded.work).toHaveLength(MAX_ANSWER_WORK_LINKS);
	expect(bounded.work.at(-1)?.opRef).toBe(`extra-op-${String(MAX_ANSWER_WORK_LINKS + 4).padStart(3, "0")}`);
	const raw = new Database(join(f.cwd, "..", "gateway.db"));
	try {
		const row = raw.query("SELECT record_json FROM requester_answers WHERE request_id = ?").get("request-1") as {
			record_json: string;
		};
		expect((JSON.parse(row.record_json) as { work: unknown[] }).work).toHaveLength(MAX_ANSWER_WORK_LINKS);
	} finally {
		raw.close();
	}
	const template = bounded;
	const baseTime = Date.parse(template.createdAt) + 1_000;
	const longOpRef = `op-${"x".repeat(240)}`;
	const total = 100;
	f.db.transaction((tx) => {
		for (let i = 0; i < total; i++) {
			const requestId = `bulk-${String(i).padStart(3, "0")}`;
			f.db.answers.put(tx, {
				...template,
				requestId,
				createdAt: new Date(baseTime + i).toISOString(),
				work: Array.from({ length: MAX_ANSWER_WORK_LINKS }, (_, j) => ({
					jobId: `job-${String(j).padStart(3, "0")}`,
					opRef: `${longOpRef}-${String(i)}-${String(j)}`,
				})),
			});
		}
	});
	const seen = new Set<string>();
	let offset = 0;
	for (let pages = 0; pages < 10; pages++) {
		const page = f.answers({ action: "list", offset }).answers;
		if (page.length === 0) break;
		expect(Buffer.byteLength(JSON.stringify({ answers: page }))).toBeLessThanOrEqual(ANSWER_LIST_MAX_RESPONSE_BYTES);
		for (const answer of page) seen.add(answer.requestId);
		offset += page.length;
	}
	expect(seen.size).toBe(total + 1);
	expect(seen.has("request-1")).toBe(true);
	const mutation = f.answers({ action: "resolve", requestIds: ["request-1"], text: "Bounded answer" });
	expect(Buffer.byteLength(JSON.stringify(mutation))).toBeLessThanOrEqual(ANSWER_LIST_MAX_RESPONSE_BYTES);
	expect(mutation.answers.length).toBeGreaterThan(0);
	expect(f.sent).toHaveLength(1);
});

test("read-only census of a schema-55 database still counts queued work without requester_answers", async () => {
	const directory = await mkdtemp(join(tmpdir(), "requester-answers-census-"));
	const path = join(directory, "gateway.db");
	cleanups.push(async () => {
		await rm(directory, { recursive: true, force: true });
	});
	const database = await Store.open(path);
	try {
		database.transaction((tx) =>
			database.workQueue.add(tx, {
				id: "queued-1",
				originKey: key,
				name: "queued-work",
				text: "Run later",
				state: "queued",
				createdAt: new Date().toISOString(),
			}),
		);
	} finally {
		database.close();
	}
	const raw = new Database(path);
	raw.exec(`
		DROP TABLE requester_answers;
		ALTER TABLE deliveries DROP COLUMN coordinator_origin_key;
		DROP INDEX IF EXISTS broker_operations_pending_session_create_scope;
		DROP INDEX IF EXISTS monitor_events_origin_epoch_recent;
		ALTER TABLE monitor_events DROP COLUMN escalation_epoch;
		ALTER TABLE monitor_events DROP COLUMN session_origin_key;
		DELETE FROM schema_migrations WHERE version >= 56;
	`);
	raw.close();
	const readonly = await Store.openReadonly(path);
	try {
		expect(readonly.schemaVersion).toBe(55);
		const census = readonly.inspectBrokerAuthority();
		expect(census.openWork).toBe(1);
	} finally {
		readonly.close();
	}
});
