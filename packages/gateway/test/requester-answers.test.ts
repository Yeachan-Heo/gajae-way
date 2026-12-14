import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type ChatMessagePayload, type OriginRef, originKey } from "@gajae-gateway/protocol";
import { LaneGovernor } from "../src/orchestrator/lane-governor";
import { WorkLaneManager } from "../src/orchestrator/work-lane";
import { Store } from "../src/store";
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
		manager.start({ name, text: "Review", cwd, callerSessionId, ...(requestId === undefined ? {} : { requestId }) });
	const answers = (params: Record<string, unknown> = {}) =>
		manager.answers({ action: "list", callerSessionId, ...params });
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
	await f.manager.start({
		name: "foreign-work",
		text: "private",
		cwd: f.cwd,
		callerSessionId: otherCaller,
		requestId: "foreign",
	});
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
