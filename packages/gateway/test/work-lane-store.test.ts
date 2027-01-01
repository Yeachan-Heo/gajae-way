import { Database } from "bun:sqlite";
import { afterEach, describe, expect, spyOn, test } from "bun:test";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { LOOPBACK_ORIGIN, type OriginRef, originKey } from "@gajae-gateway/protocol";
import { appendAttempt, closeAttempt, createLaneJobRecord, parseLaneJobRecord } from "@gajae-gateway/subsession";
import { bootGateway } from "../src/boot";
import { buildDeliveryPayload, DeliveryService } from "../src/delivery/delivery";
import { readPinnedGjcVersion } from "../src/orchestrator/broker";
import { DatabaseStartupError, LATEST_SCHEMA_VERSION, Store } from "../src/store";
import {
	resolveLaneReportOrigin,
	terminalEvidence,
	validateWorkRuntime,
	type WorkAttemptAdmission,
	type WorkAttemptPatch,
	type WorkAttemptRuntime,
	type WorkAttemptSettlement,
	WorkAttemptStateError,
	type WorkAttemptTerminalEvidence,
	workAccepted,
	workAttemptDeliveryId,
	workAttemptReportId,
} from "../src/store/groups/work";
import type { WriteTx } from "../src/store/tx";

const START = "2026-09-08T00:00:00.000Z";
const END = "2026-09-08T00:00:10.000Z";
const SESSION = "ad2f2494-2584-4d13-b7b6-c6ac24a1087f";
const PARENT_SESSION = "bcb7f8a3-30e5-4d76-9e7e-32d2e2f51f9a";
const directories: string[] = [];
const handles: Array<{ close(): void }> = [];
afterEach(async () => {
	for (const handle of handles.splice(0)) handle.close();
	for (const directory of directories.splice(0)) await rm(directory, { recursive: true, force: true });
});

async function fixture() {
	const directory = await mkdtemp(join(tmpdir(), "work-lane-store-"));
	directories.push(directory);
	const path = join(directory, "gateway.db");
	const database = await Store.open(path);
	handles.push(database);
	const canonicalAgentDir = join(await realpath(directory), "agent");
	const authority = { canonicalAgentDir, identity: `gjc:${canonicalAgentDir}` };
	database.transaction((tx) =>
		database.bindings.initializeAuthority(tx, authority, database.inspectBrokerAuthority().populated),
	);
	expect(
		database.transaction((tx) =>
			database.bindings.recordOwnedBinding(tx, {
				authority,
				sessionId: SESSION,
				originKey: "work/task/a",
				epoch: 0,
				repo: "/work",
			}),
		),
	).toBe(true);
	const raw = new Database(path);
	handles.push(raw);
	const record = appendAttempt(
		createLaneJobRecord({
			jobId: "lanejob-61",
			branch: "main",
			worktreePath: "/work",
			sessionId: SESSION,
			now: () => new Date(START),
		}),
		{ opRef: "gw-work-store-a", sessionId: SESSION, startedAt: START },
	);
	const runtime: WorkAttemptRuntime = {
		opRef: "gw-work-store-a",
		jobId: record.jobId,
		laneKey: "work-a",
		sessionKey: "work/task/a",
		sessionId: SESSION,
		epoch: 0,
		cwd: "/work",
		startedAt: START,
		mode: "start",
		sendPhase: "prepared",
		sendEvidence: null,
		terminal: null,
		output: { disposition: "pending", reads: 0, nextReadAt: null, excerpt: null, proof: null, knownSilence: null },
		parent: { kind: "persona", originKey: originKey(LOOPBACK_ORIGIN), origin: LOOPBACK_ORIGIN },
		reportId: workAttemptReportId(database.instanceId, record.jobId, "gw-work-store-a"),
		wakeReportId: null,
		noticeHash: null,
		deliveryId: workAttemptDeliveryId(database.instanceId, record.jobId, "gw-work-store-a"),
		decision: "undecided",
		settledAt: null,
		version: 0,
	};
	const closed = closeAttempt({ record, opRef: runtime.opRef, endState: "completed", endedAt: END });
	const settlement: WorkAttemptSettlement = {
		terminal: {
			kind: "broker",
			observedAt: END,
			reasonCode: "end_turn",
			status: { status: "terminal_ok", receiptState: "present", outcome: { reason: "end_turn" } },
		},
		output: { ...runtime.output, disposition: "unavailable" },
		decision: "report",
		settledAt: END,
	};
	const payload = buildDeliveryPayload(
		runtime.opRef,
		LOOPBACK_ORIGIN,
		"[lane a] completed: output_unavailable",
		runtime.deliveryId,
	)!;
	const admission: WorkAttemptAdmission = {
		kind: "persona",
		row: {
			messageId: runtime.reportId,
			originKey: originKey(LOOPBACK_ORIGIN),
			originRefJson: JSON.stringify(LOOPBACK_ORIGIN),
			body: payload.text,
			receivedAt: END,
		},
		fallbackPayload: payload,
	};
	return { directory, path, database, raw, authority, record, runtime, closed, settlement, payload, admission };
}

function touchWorkSession(database: Store, tx: WriteTx, runtime: WorkAttemptRuntime, at: string): void {
	database.bindings.touchWorkSession(
		tx,
		runtime.sessionKey,
		runtime.sessionId,
		runtime.epoch,
		at,
		JSON.stringify({ platform: "work", kind: "task", conversationId: runtime.sessionKey.slice("work/task/".length) }),
	);
}

function prepareAttempt(
	database: Store,
	tx: WriteTx,
	runtime: WorkAttemptRuntime,
	record: ReturnType<typeof appendAttempt>,
): void {
	const binding = database.bindings.getSessionRecord(runtime.sessionKey);
	database.work.workAttemptPrepare(
		tx,
		runtime,
		record,
		runtime.mode === "historical" || (binding?.sessionId === runtime.sessionId && binding.epoch === runtime.epoch),
	);
	touchWorkSession(database, tx, runtime, runtime.startedAt);
}

function updateAttempt(
	database: Store,
	tx: WriteTx,
	opRef: string,
	expectedVersion: number,
	patch: WorkAttemptPatch,
): WorkAttemptRuntime | undefined {
	const current = database.work.workAttemptGet(opRef);
	const updated = database.work.workAttemptUpdate(tx, opRef, expectedVersion, patch);
	if (current && updated && !workAccepted(current) && workAccepted(updated) && updated.noticeHash !== null)
		database.core.metaSet(
			`lane-notice:${updated.sessionKey}`,
			JSON.stringify({ epoch: updated.epoch, hash: updated.noticeHash }),
		);
	return updated;
}

function settleAttempt(
	database: Store,
	tx: WriteTx,
	opRef: string,
	expectedVersion: number,
	record: ReturnType<typeof closeAttempt>,
	patch: WorkAttemptSettlement,
	admission?: WorkAttemptAdmission,
) {
	const personaSession =
		admission?.kind === "persona" ? database.bindings.getSessionRecord(admission.row.originKey) : undefined;
	const checks = {
		...(admission?.kind === "persona"
			? {
					personaSessionExists: personaSession !== undefined,
					personaSessionBound: personaSession !== undefined && personaSession.sessionId !== "",
					personaMessageExists: database.inbox.messageExists(admission.row.messageId),
				}
			: {}),
		...(admission?.kind === "lane"
			? { laneParentAvailable: database.work.laneParentAvailable(admission.report.parentName) }
			: {}),
	};
	const result = database.work.workAttemptSettle(tx, opRef, expectedVersion, record, patch, admission, checks);
	if (!result) return undefined;
	touchWorkSession(database, tx, result.runtime, result.runtime.settledAt!);
	if (result.runtime.decision === "reported" && admission?.kind === "persona") {
		if (
			!database.inbox.enqueue(tx, {
				messageId: admission.row.messageId,
				originKey: admission.row.originKey,
				originRefJson: resolveLaneReportOrigin(result.runtime.parent, admission.row.originRefJson),
				body: admission.row.body,
				receivedAt: result.runtime.settledAt!,
				source: "lane_report",
			})
		)
			throw new Error("lane report inbound conflict");
	}
	for (const payload of [result.fallbackPayload, result.childFallback]) {
		if (!payload) continue;
		database.outbox.enqueue(tx, {
			deliveryId: payload.deliveryId!,
			turnId: payload.turnId,
			originKey: originKey(payload.origin),
			payloadJson: JSON.stringify(payload),
		});
	}
	return result;
}
function seedLinkedWakeReport(
	f: Awaited<ReturnType<typeof fixture>>,
	root: { readonly originKey: string; readonly origin: OriginRef } | null,
	withSourceRuntime = true,
): string {
	const childName = "child";
	const childOpRef = "gw-child-op";
	const childJobId = `lanejob-${Buffer.from(childName, "utf8").toString("hex")}`;
	const reportId = workAttemptReportId(f.database.instanceId, childJobId, childOpRef);
	if (withSourceRuntime) {
		const childRecord = appendAttempt(
			createLaneJobRecord({
				jobId: childJobId,
				branch: "main",
				worktreePath: "/child",
				sessionId: PARENT_SESSION,
				now: () => new Date(START),
			}),
			{ opRef: childOpRef, sessionId: PARENT_SESSION, startedAt: START },
		);
		const childRuntime: WorkAttemptRuntime = {
			...f.runtime,
			opRef: childOpRef,
			jobId: childJobId,
			laneKey: "work-child",
			sessionKey: "work/task/child",
			sessionId: PARENT_SESSION,
			cwd: "/child",
			reportId,
			deliveryId: workAttemptDeliveryId(f.database.instanceId, childJobId, childOpRef),
		};
		f.database.transaction((tx) => {
			f.database.bindings.recordOwnedBinding(tx, {
				authority: f.authority,
				sessionId: PARENT_SESSION,
				originKey: "work/task/child",
				epoch: 0,
				repo: "/child",
			});
			prepareAttempt(f.database, tx, childRuntime, childRecord);
		});
	}
	f.raw
		.query(
			"INSERT INTO lane_reports (report_id, parent_name, child_name, child_op_ref, body, root_json, state, claim_kind, claim_ref, claim_target_op_ref, claim_seq, hold_reason, consumed_op_ref, created_at, updated_at) VALUES (?, 'a', ?, ?, ?, ?, 'claimed', 'wake', ?, NULL, 1, NULL, NULL, ?, ?)",
		)
		.run(
			reportId,
			childName,
			childOpRef,
			"[lane child] completed: child output",
			root === null ? null : JSON.stringify(root),
			f.runtime.opRef,
			START,
			START,
		);
	return reportId;
}

function successorAttempt(f: Awaited<ReturnType<typeof fixture>>, name = "successor") {
	const sessionId = name === "successor" ? PARENT_SESSION : "c7360739-d04c-4177-a379-ab6b98f73a40";
	const opRef = `gw-work-${name}`;
	const jobId = `lanejob-${Buffer.from(name, "utf8").toString("hex")}`;
	const cwd = `/work-${name}`;
	const record = appendAttempt(
		createLaneJobRecord({ jobId, branch: "main", worktreePath: cwd, sessionId, now: () => new Date(END) }),
		{ opRef, sessionId, startedAt: END },
	);
	const runtime: WorkAttemptRuntime = {
		...f.runtime,
		opRef,
		jobId,
		laneKey: `work-${name}`,
		sessionKey: `work/task/${name}`,
		sessionId,
		cwd,
		startedAt: END,
		reportId: workAttemptReportId(f.database.instanceId, jobId, opRef),
		deliveryId: workAttemptDeliveryId(f.database.instanceId, jobId, opRef),
		successorOf: {
			name: "a",
			opRef: f.runtime.opRef,
			sessionId: SESSION,
			baseSha: "a".repeat(40),
			authorizedAt: END,
		},
	};
	f.database.transaction((tx) =>
		f.database.bindings.recordOwnedBinding(tx, {
			authority: f.authority,
			sessionId,
			originKey: runtime.sessionKey,
			epoch: 0,
			repo: cwd,
		}),
	);
	return { runtime, record };
}

function holdParent(f: Awaited<ReturnType<typeof fixture>>, record = f.record): void {
	const held = { ...record, state: "awaiting_operator" as const, updatedAt: END };
	f.database.transaction((tx) =>
		f.database.work.putLaneJob(tx, { ...held, laneKey: f.runtime.laneKey, json: JSON.stringify(held) }),
	);
}

function prepareRootlessChild(f: Awaited<ReturnType<typeof fixture>>) {
	const name = "child";
	const jobId = `lanejob-${Buffer.from(name, "utf8").toString("hex")}`;
	const opRef = "gw-work-child";
	const record = appendAttempt(
		createLaneJobRecord({
			jobId,
			branch: "main",
			worktreePath: "/child",
			sessionId: PARENT_SESSION,
			now: () => new Date(START),
		}),
		{ opRef, sessionId: PARENT_SESSION, startedAt: START },
	);
	const runtime: WorkAttemptRuntime = {
		...f.runtime,
		opRef,
		jobId,
		laneKey: "work-child",
		sessionKey: "work/task/child",
		sessionId: PARENT_SESSION,
		cwd: "/child",
		parent: { kind: "lane", name: "a", root: null },
		reportId: workAttemptReportId(f.database.instanceId, jobId, opRef),
		deliveryId: workAttemptDeliveryId(f.database.instanceId, jobId, opRef),
	};
	const admission: WorkAttemptAdmission = {
		kind: "lane",
		report: {
			reportId: runtime.reportId,
			parentName: "a",
			childName: name,
			childOpRef: opRef,
			body: "child result",
			root: null,
		},
		fallbackPayload: null,
	};
	f.database.transaction((tx) => {
		f.database.bindings.recordOwnedBinding(tx, {
			authority: f.authority,
			sessionId: PARENT_SESSION,
			originKey: runtime.sessionKey,
			epoch: 0,
			repo: runtime.cwd,
		});
		prepareAttempt(f.database, tx, runtime, record);
	});
	const closed = closeAttempt({ record, opRef, endState: "completed", endedAt: END });
	return { runtime, admission, closed };
}

describe("work attempt durable transactions", () => {
	test("authorization owner identities are canonical, optional, and immutable", async () => {
		const f = await fixture();
		const persona = { kind: "persona" as const, originKey: originKey(LOOPBACK_ORIGIN) };
		const valid = [
			undefined,
			null,
			persona,
			{ kind: "lane" as const, name: "parent", rootOriginKey: null },
			{ kind: "lane" as const, name: "parent", rootOriginKey: persona.originKey },
		];
		for (const authorizationOwner of valid)
			expect(() =>
				validateWorkRuntime({ ...f.runtime, parent: null, mode: "run", authorizationOwner }, f.database.instanceId),
			).not.toThrow();
		for (const authorizationOwner of [
			{ kind: "persona", originKey: "loopback/loopback/loopback/extra" },
			{ kind: "persona", originKey: "work/task/parent" },
			{ kind: "persona", originKey: persona.originKey, extra: true },
			{ kind: "lane", name: "bad/name", rootOriginKey: null },
			{ kind: "lane", name: "parent", rootOriginKey: "monitor/eventtype/child" },
			{ kind: "lane", name: "parent" },
			{ kind: "unknown" },
		]) {
			expect(() =>
				validateWorkRuntime({ ...f.runtime, authorizationOwner } as WorkAttemptRuntime, f.database.instanceId),
			).toThrow();
		}
		const runtime: WorkAttemptRuntime = { ...f.runtime, mode: "run", parent: null, authorizationOwner: persona };
		f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record));
		expect(f.database.work.workAttemptGet(runtime.opRef)?.authorizationOwner).toEqual(persona);
		expect(() =>
			f.database.transaction((tx) =>
				updateAttempt(f.database, tx, runtime.opRef, 0, {
					authorizationOwner: null,
				} as WorkAttemptPatch),
			),
		).toThrow(WorkAttemptStateError);
		expect(f.database.work.workAttemptGet(runtime.opRef)).toEqual(runtime);
	});

	test("rootless child settlement still reports to an ordinary running parent", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		const child = prepareRootlessChild(f);
		const result = f.database.transaction((tx) =>
			settleAttempt(f.database, tx, child.runtime.opRef, 0, child.closed, f.settlement, child.admission),
		);
		expect(result?.runtime.decision).toBe("reported");
		expect(f.database.work.laneReportGet(child.runtime.reportId)).toMatchObject({
			parent_name: "a",
			root_json: null,
			state: "pending",
		});
		expect(f.database.outbox.rows()).toHaveLength(0);
	});

	test("rootless child settlement retains a durable report for an accepted open held parent", async () => {
		const f = await fixture();
		f.database.transaction((tx) => {
			prepareAttempt(f.database, tx, f.runtime, f.record);
			updateAttempt(f.database, tx, f.runtime.opRef, 0, {
				sendPhase: "accepted",
				sendEvidence: { source: "receipt", observedAt: START },
			});
		});
		holdParent(f);
		const child = prepareRootlessChild(f);
		const before = f.database.work.workAttemptGet(f.runtime.opRef);
		const result = f.database.transaction((tx) =>
			settleAttempt(f.database, tx, child.runtime.opRef, 0, child.closed, f.settlement, child.admission),
		);
		expect(result?.runtime.decision).toBe("reported");
		expect(f.database.work.laneReportGet(child.runtime.reportId)).toMatchObject({
			parent_name: "a",
			child_name: "child",
			child_op_ref: child.runtime.opRef,
			body: "child result",
			root_json: null,
			state: "pending",
		});
		expect(f.database.outbox.rows()).toHaveLength(0);
		expect(f.database.work.workAttemptGet(f.runtime.opRef)).toEqual(before);
		expect(before).toMatchObject({ settledAt: null, terminal: null, decision: "undecided" });
		expect(before?.turnEndObservedAt).toBeUndefined();
		expect(parseLaneJobRecord(f.database.work.laneJobJson(f.runtime.jobId)!).attempts[0]?.endedAt).toBeUndefined();
	});

	test("held parent admission requires an accepted open attempt and current binding, including during terminal reconciliation", async () => {
		for (const scenario of ["prepared", "settled", "turn_end", "terminal", "wrong_session", "wrong_epoch"] as const) {
			const f = await fixture();
			f.database.transaction((tx) => {
				prepareAttempt(f.database, tx, f.runtime, f.record);
				if (scenario !== "prepared")
					updateAttempt(f.database, tx, f.runtime.opRef, 0, {
						sendPhase: "accepted",
						sendEvidence: { source: "receipt", observedAt: START },
					});
			});
			if (scenario === "settled") {
				f.database.transaction((tx) =>
					settleAttempt(f.database, tx, f.runtime.opRef, 1, f.closed, f.settlement, f.admission),
				);
				holdParent(f, f.closed);
			} else {
				if (scenario === "turn_end")
					f.database.transaction((tx) => updateAttempt(f.database, tx, f.runtime.opRef, 1, { turnEndObservedAt: END }));
				if (scenario === "terminal")
					f.database.transaction((tx) =>
						updateAttempt(f.database, tx, f.runtime.opRef, 1, {
							terminal: { kind: "local", observedAt: END, reasonCode: "session_dead" },
						}),
					);
				holdParent(f);
			}
			if (scenario === "wrong_session")
				f.raw
					.query("UPDATE sessions SET gjc_session_id = ? WHERE origin_key = ?")
					.run(PARENT_SESSION, f.runtime.sessionKey);
			if (scenario === "wrong_epoch")
				f.raw.query("UPDATE sessions SET epoch = epoch + 1 WHERE origin_key = ?").run(f.runtime.sessionKey);
			const outboxBeforeChild = f.database.outbox.rows();
			const child = prepareRootlessChild(f);
			const result = f.database.transaction((tx) =>
				settleAttempt(f.database, tx, child.runtime.opRef, 0, child.closed, f.settlement, child.admission),
			);
			if (scenario === "turn_end" || scenario === "terminal") {
				expect(result?.runtime.decision).toBe("reported");
				expect(f.database.work.laneReportGet(child.runtime.reportId)).toMatchObject({
					state: "pending",
					root_json: null,
				});
			} else {
				expect(result?.runtime.decision).toBe("no_target");
				expect(f.database.work.laneReportGet(child.runtime.reportId)).toBeUndefined();
			}
			expect(f.database.outbox.rows()).toEqual(outboxBeforeChild);
		}
	});

	test("rootless child admission cannot substitute a different owner or disclosure root", async () => {
		const f = await fixture();
		f.database.transaction((tx) => {
			prepareAttempt(f.database, tx, f.runtime, f.record);
			updateAttempt(f.database, tx, f.runtime.opRef, 0, {
				sendPhase: "accepted",
				sendEvidence: { source: "receipt", observedAt: START },
			});
		});
		holdParent(f);
		const child = prepareRootlessChild(f);
		const admission = child.admission;
		if (admission.kind !== "lane") throw new Error("expected lane admission");
		for (const report of [
			{ ...admission.report, parentName: "other" },
			{ ...admission.report, root: { originKey: originKey(LOOPBACK_ORIGIN), origin: LOOPBACK_ORIGIN } },
		]) {
			expect(() =>
				f.database.transaction((tx) =>
					settleAttempt(f.database, tx, child.runtime.opRef, 0, child.closed, f.settlement, { ...admission, report }),
				),
			).toThrow(WorkAttemptStateError);
		}
		expect(f.database.work.workAttemptGet(child.runtime.opRef)?.settledAt).toBeNull();
		expect(f.database.work.laneReportGet(child.runtime.reportId)).toBeUndefined();
		expect(f.database.outbox.rows()).toHaveLength(0);
	});

	test("successor prepare links both directions, preserves open execution and refuses a second successor", async () => {
		const f = await fixture();
		f.database.transaction((tx) => {
			prepareAttempt(f.database, tx, f.runtime, f.record);
			updateAttempt(f.database, tx, f.runtime.opRef, 0, {
				sendPhase: "accepted",
				sendEvidence: { source: "receipt", observedAt: START },
			});
		});
		const successor = successorAttempt(f);
		f.database.transaction((tx) => prepareAttempt(f.database, tx, successor.runtime, successor.record));
		const link = { name: "successor", opRef: successor.runtime.opRef, sessionId: successor.runtime.sessionId };
		expect(f.database.work.workAttemptGet(f.runtime.opRef)).toMatchObject({
			successor: link,
			settledAt: null,
			terminal: null,
			version: 2,
		});
		expect(f.database.work.workAttemptGet(f.runtime.opRef)?.turnEndObservedAt).toBeUndefined();
		expect(parseLaneJobRecord(f.database.work.laneJobJson(f.runtime.jobId)!).attempts[0]?.endedAt).toBeUndefined();
		expect(f.database.work.workAttemptGet(successor.runtime.opRef)?.successorOf).toEqual(successor.runtime.successorOf);
		f.database.transaction((tx) => {
			updateAttempt(f.database, tx, f.runtime.opRef, 2, { output: { ...f.runtime.output, nextReadAt: END } });
			updateAttempt(f.database, tx, successor.runtime.opRef, 0, {
				sendPhase: "accepted",
				sendEvidence: { source: "receipt", observedAt: END },
			});
		});
		expect(f.database.work.workAttemptGet(f.runtime.opRef)?.successor).toEqual(link);
		expect(f.database.work.workAttemptGet(successor.runtime.opRef)?.successorOf).toEqual(successor.runtime.successorOf);
		expect(
			f.database.transaction((tx) => updateAttempt(f.database, tx, f.runtime.opRef, 3, { successor: link }))?.version,
		).toBe(3);
		for (const replacement of [undefined, { ...link, name: "other" }]) {
			expect(() =>
				f.database.transaction((tx) => updateAttempt(f.database, tx, f.runtime.opRef, 3, { successor: replacement })),
			).toThrow(WorkAttemptStateError);
		}
		const duplicate = successorAttempt(f, "duplicate");
		expect(() =>
			f.database.transaction((tx) => prepareAttempt(f.database, tx, duplicate.runtime, duplicate.record)),
		).toThrow(WorkAttemptStateError);
		expect(f.database.work.workAttemptGet(duplicate.runtime.opRef)).toBeUndefined();
		expect(f.database.work.laneJobJson(duplicate.runtime.jobId)).toBeUndefined();
		expect(f.database.work.workAttemptGet(f.runtime.opRef)?.successor).toEqual(link);
		expect(() =>
			f.database.transaction((tx) =>
				updateAttempt(f.database, tx, successor.runtime.opRef, 1, {
					output: successor.runtime.output,
					successorOf: { ...successor.runtime.successorOf!, baseSha: "b".repeat(40) },
				} as WorkAttemptPatch),
			),
		).toThrow(WorkAttemptStateError);
		f.database.transaction((tx) =>
			settleAttempt(f.database, tx, f.runtime.opRef, 3, f.closed, f.settlement, f.admission),
		);
		expect(f.database.work.workAttemptGet(f.runtime.opRef)?.successor).toEqual(link);
	});

	test("successor prepare rejects mismatched predecessor identity and rolls back link on insert failure", async () => {
		const f = await fixture();
		f.database.transaction((tx) => {
			prepareAttempt(f.database, tx, f.runtime, f.record);
			updateAttempt(f.database, tx, f.runtime.opRef, 0, {
				sendPhase: "accepted",
				sendEvidence: { source: "receipt", observedAt: START },
			});
		});
		const successor = successorAttempt(f);
		for (const source of [
			{ ...successor.runtime.successorOf!, name: "wrong" },
			{ ...successor.runtime.successorOf!, name: "bad/name" },
			{ ...successor.runtime.successorOf!, sessionId: "c7360739-d04c-4177-a379-ab6b98f73a40" },
			{ ...successor.runtime.successorOf!, sessionId: "not-a-uuid" },
			{ ...successor.runtime.successorOf!, opRef: "gw-missing-source" },
			{ ...successor.runtime.successorOf!, baseSha: "not-a-sha" },
			{ ...successor.runtime.successorOf!, authorizedAt: "not-a-timestamp" },
		]) {
			expect(() =>
				f.database.transaction((tx) =>
					prepareAttempt(f.database, tx, { ...successor.runtime, successorOf: source }, successor.record),
				),
			).toThrow(WorkAttemptStateError);
		}
		f.raw.exec("CREATE TRIGGER fault BEFORE INSERT ON work_attempt_runtime BEGIN SELECT RAISE(ABORT, 'fault'); END");
		expect(() =>
			f.database.transaction((tx) => prepareAttempt(f.database, tx, successor.runtime, successor.record)),
		).toThrow();
		expect(f.database.work.workAttemptGet(f.runtime.opRef)?.successor).toBeUndefined();
		expect(f.database.work.workAttemptGet(f.runtime.opRef)?.version).toBe(1);
		expect(f.database.work.workAttemptGet(successor.runtime.opRef)).toBeUndefined();
		expect(f.database.work.laneJobJson(successor.runtime.jobId)).toBeUndefined();
	});

	test("successor prepare fences definitive terminal evidence but permits an unresolved missing receipt", async () => {
		for (const evidence of [
			{ status: "terminal_ok", receiptState: "present", reasonCode: "end_turn" },
			{ status: "failed", receiptState: "present", reasonCode: "sdk_failed" },
			{ status: "terminal_ok", receiptState: "missing", reasonCode: "terminal_missing_receipt" },
		] as const) {
			const f = await fixture();
			f.database.transaction((tx) => {
				prepareAttempt(f.database, tx, f.runtime, f.record);
				updateAttempt(f.database, tx, f.runtime.opRef, 0, {
					sendPhase: "accepted",
					sendEvidence: { source: "receipt", observedAt: START },
					terminal: {
						kind: "broker",
						observedAt: END,
						reasonCode: evidence.reasonCode,
						status: { status: evidence.status, receiptState: evidence.receiptState, outcome: { reason: "end_turn" } },
					},
				});
			});
			const successor = successorAttempt(f);
			const before = f.database.work.workAttemptGet(f.runtime.opRef)!;
			expect(before).toMatchObject({ sendPhase: "accepted", settledAt: null, decision: "undecided" });
			expect(before.turnEndObservedAt).toBeUndefined();
			const prepare = () =>
				f.database.transaction((tx) => prepareAttempt(f.database, tx, successor.runtime, successor.record));
			if (evidence.receiptState === "present") {
				expect(prepare).toThrow(WorkAttemptStateError);
				expect(f.database.work.workAttemptGet(f.runtime.opRef)).toEqual(before);
				expect(f.database.work.workAttemptGet(successor.runtime.opRef)).toBeUndefined();
				expect(f.database.work.laneJobJson(successor.runtime.jobId)).toBeUndefined();
			} else {
				prepare();
				expect(f.database.work.workAttemptGet(f.runtime.opRef)).toMatchObject({
					terminal: before.terminal,
					settledAt: null,
					decision: "undecided",
					successor: { opRef: successor.runtime.opRef },
				});
				expect(f.database.work.workAttemptGet(successor.runtime.opRef)?.parent).toEqual(before.parent);
			}
			expect(parseLaneJobRecord(f.database.work.laneJobJson(f.runtime.jobId)!).attempts[0]?.endedAt).toBeUndefined();
			expect(f.database.outbox.rows()).toHaveLength(0);
		}
	});

	test("successor request fingerprint is optional, canonical, linked, private and immutable", async () => {
		const f = await fixture();
		f.database.transaction((tx) => {
			prepareAttempt(f.database, tx, f.runtime, f.record);
			updateAttempt(f.database, tx, f.runtime.opRef, 0, {
				sendPhase: "accepted",
				sendEvidence: { source: "receipt", observedAt: START },
			});
		});
		const successor = successorAttempt(f);
		const fingerprint = "a1".repeat(32);
		expect(() => validateWorkRuntime(successor.runtime, f.database.instanceId)).not.toThrow();
		expect(() =>
			validateWorkRuntime({ ...successor.runtime, successorRequestFingerprint: fingerprint }, f.database.instanceId),
		).not.toThrow();
		for (const value of [null, 42, {}, "", "a".repeat(63), "a".repeat(65), "A".repeat(64), "g".repeat(64)]) {
			expect(() =>
				validateWorkRuntime(
					{ ...successor.runtime, successorRequestFingerprint: value } as WorkAttemptRuntime,
					f.database.instanceId,
				),
			).toThrow(WorkAttemptStateError);
		}
		expect(() =>
			validateWorkRuntime({ ...f.runtime, successorRequestFingerprint: fingerprint }, f.database.instanceId),
		).toThrow(WorkAttemptStateError);
		const runtime = { ...successor.runtime, successorRequestFingerprint: fingerprint };
		f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, successor.record));
		expect(f.database.work.workAttemptGet(runtime.opRef)).toMatchObject({ successorRequestFingerprint: fingerprint });
		const stored = f.raw.query("SELECT record_json FROM work_attempt_runtime WHERE op_ref = ?").get(runtime.opRef) as {
			record_json: string;
		};
		expect(stored.record_json).not.toContain('"task"');
		expect(stored.record_json).not.toContain('"model"');
		for (const replacement of [undefined, "b".repeat(64)]) {
			expect(() =>
				f.database.transaction((tx) =>
					updateAttempt(f.database, tx, runtime.opRef, 0, {
						successorRequestFingerprint: replacement,
					} as WorkAttemptPatch),
				),
			).toThrow(WorkAttemptStateError);
		}
		expect(f.database.work.workAttemptGet(runtime.opRef)).toEqual(runtime);
		expect(f.database.work.workAttemptGet(f.runtime.opRef)?.settledAt).toBeNull();
	});

	test("linked lane lookup is bounded and projects the newest forward link without rewriting old links", async () => {
		const f = await fixture();
		f.database.transaction((tx) => {
			prepareAttempt(f.database, tx, f.runtime, f.record);
			updateAttempt(f.database, tx, f.runtime.opRef, 0, {
				sendPhase: "accepted",
				sendEvidence: { source: "receipt", observedAt: START },
			});
		});
		const first = successorAttempt(f);
		f.database.transaction((tx) => prepareAttempt(f.database, tx, first.runtime, first.record));
		const reportAdmission = (runtime: WorkAttemptRuntime): WorkAttemptAdmission => {
			const payload = buildDeliveryPayload(runtime.opRef, LOOPBACK_ORIGIN, "completed", runtime.deliveryId)!;
			return {
				kind: "persona",
				row: {
					messageId: runtime.reportId,
					originKey: originKey(LOOPBACK_ORIGIN),
					originRefJson: JSON.stringify(LOOPBACK_ORIGIN),
					body: payload.text,
					receivedAt: END,
				},
				fallbackPayload: payload,
			};
		};
		const firstClosed = closeAttempt({
			record: first.record,
			opRef: first.runtime.opRef,
			endState: "completed",
			endedAt: END,
		});
		f.database.transaction((tx) =>
			settleAttempt(f.database, tx, first.runtime.opRef, 0, firstClosed, f.settlement, reportAdmission(first.runtime)),
		);
		const nextOpRef = "gw-work-successor-continuation";
		const nextRecord = appendAttempt(firstClosed, { opRef: nextOpRef, sessionId: PARENT_SESSION, startedAt: END });
		const nextSuccessor = {
			...first.runtime,
			opRef: nextOpRef,
			startedAt: END,
			successorOf: undefined,
			reportId: workAttemptReportId(f.database.instanceId, first.runtime.jobId, nextOpRef),
			deliveryId: workAttemptDeliveryId(f.database.instanceId, first.runtime.jobId, nextOpRef),
		};
		f.database.transaction((tx) => prepareAttempt(f.database, tx, nextSuccessor, nextRecord));
		let record = f.record;
		let current = f.database.work.workAttemptGet(f.runtime.opRef)!;
		for (let i = 1; i <= 24; i++) {
			const closed = closeAttempt({ record, opRef: current.opRef, endState: "completed", endedAt: END });
			f.database.transaction((tx) =>
				settleAttempt(f.database, tx, current.opRef, current.version, closed, f.settlement, reportAdmission(current)),
			);
			const opRef = `gw-work-history-${i}`;
			record = appendAttempt(closed, { opRef, sessionId: SESSION, startedAt: END });
			current = {
				...f.runtime,
				opRef,
				startedAt: END,
				reportId: workAttemptReportId(f.database.instanceId, f.runtime.jobId, opRef),
				deliveryId: workAttemptDeliveryId(f.database.instanceId, f.runtime.jobId, opRef),
			};
			f.database.transaction((tx) => prepareAttempt(f.database, tx, current, record));
		}
		const get = spyOn(f.database.work, "workAttemptGet");
		try {
			expect(f.database.work.workAttemptLinkedByLane(f.runtime.laneKey, "successor")?.opRef).toBe(f.runtime.opRef);
			expect(get.mock.calls.length).toBeLessThanOrEqual(1);
			get.mockClear();
			expect(f.database.work.workAttemptLinkedByLane(first.runtime.laneKey, "successorOf")?.opRef).toBe(
				first.runtime.opRef,
			);
			expect(get.mock.calls.length).toBeLessThanOrEqual(1);
			get.mockClear();
			expect(f.database.work.workAttemptLinkedByLane(f.runtime.laneKey, "successorOf")).toBeUndefined();
			expect(get.mock.calls.length).toBeLessThanOrEqual(1);
		} finally {
			get.mockRestore();
		}
		f.database.transaction((tx) =>
			updateAttempt(f.database, tx, current.opRef, 0, {
				sendPhase: "accepted",
				sendEvidence: { source: "receipt", observedAt: END },
			}),
		);
		const second = successorAttempt({ ...f, runtime: current }, "duplicate");
		f.database.transaction((tx) => prepareAttempt(f.database, tx, second.runtime, second.record));
		expect(f.database.work.workAttemptLinkedByLane(f.runtime.laneKey, "successor")?.opRef).toBe(current.opRef);
		expect(f.database.work.workAttemptGet(f.runtime.opRef)?.successor?.opRef).toBe(first.runtime.opRef);
		expect(f.database.work.workAttemptGet(current.opRef)?.successor?.opRef).toBe(second.runtime.opRef);
		f.raw.query("UPDATE work_attempt_runtime SET version = 99 WHERE op_ref = ?").run(current.opRef);
		expect(() => f.database.work.workAttemptLinkedByLane(f.runtime.laneKey, "successor")).toThrow(
			WorkAttemptStateError,
		);
	});

	for (const cause of ["provider", "deadline", "rejected", "runtime"] as const) {
		test(`#696 ${cause} cause and missing receipt survive durable round-trip`, async () => {
			const f = await fixture();
			f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
			const status = {
				status: "failed" as const,
				receiptState: "missing" as const,
				clientRef: f.runtime.opRef,
				error: { code: cause === "deadline" ? "prompt_deadline_exceeded" : "agent_error" },
				outcome: {
					kind: "failed",
					code: cause === "deadline" ? "prompt_deadline_exceeded" : "prompt_failed",
					phase: "post_start",
					provenance: cause === "deadline" ? "deadline" : "agent_failed",
					category:
						cause === "provider"
							? "provider_transport"
							: cause === "rejected"
								? "provider_rejected"
								: cause === "runtime"
									? "agent_runtime"
									: "deadline",
					...(cause === "provider" ? { providerCode: "server_is_overloaded" } : {}),
				},
			};
			const terminal = terminalEvidence(status, END)!;
			f.database.transaction((tx) => updateAttempt(f.database, tx, f.runtime.opRef, 0, { terminal }));
			expect(f.database.work.workAttemptGet(f.runtime.opRef)?.terminal).toEqual(terminal);
			expect(terminal.reasonCode).toBe(
				cause === "provider" ? "provider_transport" : cause === "deadline" ? "prompt_deadline_exceeded" : "sdk_failed",
			);
		});
	}
	for (const [field, token] of [
		["kind", "arbitrary"],
		["code", "private-token"],
		["providerCode", "PRIVATE_SECRET"],
		["phase", "arbitrary"],
		["category", "arbitrary"],
		["provenance", "arbitrary"],
		["message", "private text"],
		["failureCauseDiagnostic", "private diagnostic"],
		["toString", "private token"],
	] as const) {
		test(`#696 durable outcome rejects unsafe ${field}`, async () => {
			const f = await fixture();
			f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
			expect(() =>
				f.database.transaction((tx) =>
					updateAttempt(f.database, tx, f.runtime.opRef, 0, {
						terminal: {
							kind: "broker",
							observedAt: END,
							reasonCode: "sdk_failed",
							status: { status: "failed", receiptState: "missing", outcome: { [field]: token } },
						},
					}),
				),
			).toThrow();
			expect(f.database.work.workAttemptGet(f.runtime.opRef)?.terminal).toBeNull();
		});
	}
	test("#696 durable terminal identity must belong to the operation", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		for (const identity of [{ clientRef: "gw-foreign" }, { turnId: "private arbitrary identity" }]) {
			expect(() =>
				f.database.transaction((tx) =>
					updateAttempt(f.database, tx, f.runtime.opRef, 0, {
						terminal: {
							kind: "broker",
							observedAt: END,
							reasonCode: "sdk_failed",
							status: { status: "failed", receiptState: "missing", ...identity },
						},
					}),
				),
			).toThrow();
		}
	});
	for (const mode of ["start", "run"] as const) {
		test(`${mode} publishes worker metadata and activity atomically at prepare and settlement`, async () => {
			const f = await fixture();
			const runtime = { ...f.runtime, mode, parent: mode === "start" ? f.runtime.parent : null };
			const settlement = { ...f.settlement, decision: mode === "start" ? ("report" as const) : ("no_target" as const) };
			const admission = mode === "start" ? f.admission : undefined;
			const expectedDecision = mode === "start" ? "fallback" : "no_target";
			const identity = () =>
				f.database.bindings.sessionIdentityRows().find((row) => row.origin_key === runtime.sessionKey);
			const workerOrigin = JSON.stringify({ platform: "work", kind: "task", conversationId: "a" });
			// An AFTER fault proves both assignments roll back even after the UPDATE executes.
			f.raw.exec("CREATE TRIGGER fault AFTER UPDATE ON sessions BEGIN SELECT RAISE(ABORT, 'fault'); END");
			expect(() => f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record))).toThrow();
			expect(identity()).toMatchObject({ origin_ref_json: null, last_activity_at: null });
			expect(f.database.work.workAttemptGet(runtime.opRef)).toBeUndefined();
			expect(f.database.work.laneJobJson(runtime.jobId)).toBeUndefined();
			f.raw.exec("DROP TRIGGER fault");
			f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record));
			expect(identity()).toMatchObject({ origin_ref_json: workerOrigin, last_activity_at: START });
			// Simulate missing legacy metadata to prove settlement restores it too.
			f.raw.query("UPDATE sessions SET origin_ref_json = NULL WHERE origin_key = ?").run(runtime.sessionKey);
			f.raw.exec("CREATE TRIGGER fault AFTER UPDATE ON sessions BEGIN SELECT RAISE(ABORT, 'fault'); END");
			expect(() =>
				f.database.transaction((tx) =>
					settleAttempt(f.database, tx, runtime.opRef, 0, f.closed, settlement, admission),
				),
			).toThrow();
			expect(identity()).toMatchObject({ origin_ref_json: null, last_activity_at: START });
			expect(f.database.work.workAttemptGet(runtime.opRef)?.decision).toBe("undecided");
			expect(f.database.outbox.rows()).toHaveLength(0);
			f.raw.exec("DROP TRIGGER fault");
			expect(
				f.database.transaction((tx) => settleAttempt(f.database, tx, runtime.opRef, 0, f.closed, settlement, admission))
					?.runtime.decision,
			).toBe(expectedDecision);
			expect(identity()).toMatchObject({ origin_ref_json: workerOrigin, last_activity_at: END });
		});

		test(`${mode} stale epoch settlement cannot retag or refresh a successor binding`, async () => {
			const f = await fixture();
			const runtime = { ...f.runtime, mode, parent: mode === "start" ? f.runtime.parent : null };
			f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record));
			const successorOrigin = JSON.stringify(LOOPBACK_ORIGIN);
			// Keep sessionId identical: the epoch predicate must independently fence the write.
			f.raw
				.query("UPDATE sessions SET epoch = epoch + 1, origin_ref_json = ?, last_activity_at = ? WHERE origin_key = ?")
				.run(successorOrigin, START, runtime.sessionKey);
			const before = f.database.bindings.sessionIdentityRows();
			expect(() => f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record))).toThrow();
			const requested = mode === "start" ? ("report" as const) : ("no_target" as const);
			const expected = mode === "start" ? "fallback" : "no_target";
			expect(
				f.database.transaction((tx) =>
					settleAttempt(
						f.database,
						tx,
						runtime.opRef,
						0,
						f.closed,
						{ ...f.settlement, decision: requested },
						mode === "start" ? f.admission : undefined,
					),
				)?.runtime.decision,
			).toBe(expected);
			expect(f.database.bindings.sessionIdentityRows()).toEqual(before);
		});
	}
	for (const table of ["lane_jobs", "work_attempt_runtime", "sessions"]) {
		test(`prepare rolls back history/runtime/activity when ${table} write fails`, async () => {
			const f = await fixture();
			const action = table === "sessions" ? "UPDATE" : "INSERT";
			f.raw.exec(`CREATE TRIGGER fault BEFORE ${action} ON ${table} BEGIN SELECT RAISE(ABORT, 'fault'); END`);
			expect(() => f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record))).toThrow();
			expect(f.database.work.laneJobJson(f.runtime.jobId)).toBeUndefined();
			expect(f.database.work.workAttemptGet(f.runtime.opRef)).toBeUndefined();
			expect(f.database.bindings.workLaneRows()[0]?.last_activity_at).toBeNull();
			f.raw.exec("DROP TRIGGER fault");
			f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
			expect(f.database.work.workAttemptGet(f.runtime.opRef)).toEqual(f.runtime);
			expect(f.database.bindings.workLaneRows()[0]?.last_activity_at).toBe(START);
		});
	}

	for (const table of ["work_attempt_runtime", "lane_jobs", "sessions", "deliveries"]) {
		test(`settlement rolls back all effects when ${table} write fails`, async () => {
			const f = await fixture();
			f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
			const action = table === "deliveries" ? "INSERT" : "UPDATE";
			f.raw.exec(`CREATE TRIGGER fault BEFORE ${action} ON ${table} BEGIN SELECT RAISE(ABORT, 'fault'); END`);
			expect(() =>
				f.database.transaction((tx) =>
					settleAttempt(f.database, tx, f.runtime.opRef, 0, f.closed, f.settlement, f.admission),
				),
			).toThrow();
			expect(f.database.work.workAttemptGet(f.runtime.opRef)).toEqual(f.runtime);
			expect(parseLaneJobRecord(f.database.work.laneJobJson(f.runtime.jobId)!).attempts[0]?.endedAt).toBeUndefined();
			expect(f.database.bindings.workLaneRows()[0]?.last_activity_at).toBe(START);
			expect(f.database.outbox.rows()).toHaveLength(0);
			f.raw.exec("DROP TRIGGER fault");
			expect(
				f.database.transaction((tx) =>
					settleAttempt(f.database, tx, f.runtime.opRef, 0, f.closed, f.settlement, f.admission),
				)?.runtime.decision,
			).toBe("fallback");
			expect(f.database.outbox.rows()).toHaveLength(1);
			expect(f.database.bindings.workLaneRows()[0]?.last_activity_at).toBe(END);
		});
	}

	test("CAS refuses stale settlement and duplicate decisions; pruning does not regenerate", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		const accepted = f.database.transaction((tx) =>
			updateAttempt(f.database, tx, f.runtime.opRef, 0, {
				sendPhase: "accepted",
				sendEvidence: { source: "receipt", observedAt: START },
			}),
		);
		expect(accepted?.version).toBe(1);
		expect(
			f.database.transaction((tx) =>
				settleAttempt(f.database, tx, f.runtime.opRef, 0, f.closed, f.settlement, f.admission),
			),
		).toBeUndefined();
		expect(f.database.outbox.rows()).toHaveLength(0);
		expect(
			f.database.transaction((tx) =>
				settleAttempt(f.database, tx, f.runtime.opRef, 1, f.closed, f.settlement, f.admission),
			)?.runtime.version,
		).toBe(2);
		const ledger = new DeliveryService(f.database);
		expect(ledger.confirm(f.runtime.deliveryId)).toBe("transitioned");
		expect(ledger.prune(0, Date.now() + 1000)).toBe(1);
		const reopened = await Store.open(f.path);
		handles.push(reopened);
		expect(
			reopened.transaction((tx) =>
				settleAttempt(reopened, tx, f.runtime.opRef, 2, f.closed, f.settlement, f.admission),
			),
		).toBeUndefined();
		expect(reopened.transaction((tx) => updateAttempt(reopened, tx, f.runtime.opRef, 2, {}))).toBeUndefined();
		expect(reopened.work.workAttemptGet(f.runtime.opRef)?.decision).toBe("fallback");
		expect(reopened.outbox.rows()).toHaveLength(0);
	});

	test("duplicate op and different open attempt cannot rewrite lane history", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		expect(() => f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record))).toThrow();
		const opRef = "gw-work-store-b";
		const other = {
			...f.runtime,
			opRef,
			deliveryId: workAttemptDeliveryId(f.database.instanceId, f.runtime.jobId, opRef),
		};
		const record = { ...f.record, attempts: [{ ...f.record.attempts[0]!, opRef }] };
		expect(() => f.database.transaction((tx) => prepareAttempt(f.database, tx, other, record))).toThrow();
		expect(f.database.work.workAttemptOpen()).toEqual([f.runtime]);
		expect(f.database.work.workAttemptOpen(1, f.runtime.opRef)).toEqual([]);
		expect(() => f.database.work.workAttemptOpen(1001)).toThrow();
		// SQL also protects against a second writer bypassing the accessor.
		expect(() =>
			f.raw
				.query(
					"INSERT INTO work_attempt_runtime SELECT ?, job_id, lane_key, session_id, version, settled_at, ?, record_json FROM work_attempt_runtime",
				)
				.run(opRef, other.deliveryId),
		).toThrow();
	});

	test("conflicting deterministic ledger identity aborts the entire settlement", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		new DeliveryService(f.database).prepare(
			"other-turn",
			LOOPBACK_ORIGIN,
			"other obligation",
			undefined,
			f.runtime.deliveryId,
		);
		expect(() =>
			f.database.transaction((tx) =>
				settleAttempt(f.database, tx, f.runtime.opRef, 0, f.closed, f.settlement, f.admission),
			),
		).toThrow();
		expect(f.database.work.workAttemptGet(f.runtime.opRef)?.decision).toBe("undecided");
		expect(f.database.outbox.rows()[0]?.turn_id).toBe("other-turn");
	});

	test("same-transaction delivery seam requires ownership, suppresses silence and checks duplicate payloads", async () => {
		const f = await fixture();
		const delivery = new DeliveryService(f.database);
		expect(() => delivery.persistInTransaction(undefined as never, f.payload)).toThrow("inactive_tx");
		expect(f.database.transaction((tx) => delivery.persistInTransaction(tx, f.payload))).toBe(true);
		expect(f.database.transaction((tx) => delivery.persistInTransaction(tx, f.payload))).toBe(false);
		expect(() =>
			f.database.transaction((tx) => delivery.persistInTransaction(tx, { ...f.payload, text: "changed" })),
		).toThrow();
		expect(buildDeliveryPayload("turn", LOOPBACK_ORIGIN, "NO_REPLY", "silent")).toBeUndefined();
	});

	test("known silence survives reopen and suppresses exactly once", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		const proof = {
			opRef: f.runtime.opRef,
			sessionId: SESSION,
			epoch: 0,
			observedAtMs: Date.parse(END),
			source: "turn.result" as const,
			attribution: "operation_ref" as const,
			fullness: "original" as const,
			clientRef: f.runtime.opRef,
			repo: "/work",
			terminalAt: Date.parse(END),
			contentVersion: 1 as const,
			byteLength: 8,
		};
		const output = { ...f.runtime.output, disposition: "silent" as const, knownSilence: proof, proof, excerpt: null };
		expect(f.database.transaction((tx) => updateAttempt(f.database, tx, f.runtime.opRef, 0, { output }))?.version).toBe(
			1,
		);
		expect(
			f.database.transaction((tx) => updateAttempt(f.database, tx, f.runtime.opRef, 0, { output })),
		).toBeUndefined();
		const reopened = await Store.open(f.path);
		handles.push(reopened);
		expect(reopened.work.workAttemptGet(f.runtime.opRef)?.output.knownSilence).toEqual(proof);
		expect(() =>
			reopened.transaction((tx) => updateAttempt(reopened, tx, f.runtime.opRef, 1, { output: f.runtime.output })),
		).toThrow();
		const suppressed = { ...f.settlement, output, decision: "suppressed" as const };
		expect(
			reopened.transaction((tx) => settleAttempt(reopened, tx, f.runtime.opRef, 1, f.closed, suppressed))?.runtime
				.decision,
		).toBe("suppressed");
		expect(
			reopened.transaction((tx) => settleAttempt(reopened, tx, f.runtime.opRef, 2, f.closed, suppressed)),
		).toBeUndefined();
		expect(reopened.outbox.rows()).toHaveLength(0);
	});

	test("silent persona report without a bound session settles suppressed from its base version", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		const proof = {
			opRef: f.runtime.opRef,
			sessionId: SESSION,
			epoch: 0,
			observedAtMs: Date.parse(END),
			source: "turn.result" as const,
			attribution: "operation_ref" as const,
			fullness: "original" as const,
			clientRef: f.runtime.opRef,
			repo: f.runtime.cwd,
			terminalAt: Date.parse(END),
			contentVersion: 1 as const,
			byteLength: 8,
		};
		const output = { ...f.runtime.output, disposition: "silent" as const, knownSilence: proof, proof, excerpt: null };
		const staged = f.database.transaction((tx) =>
			updateAttempt(f.database, tx, f.runtime.opRef, 0, { terminal: f.settlement.terminal, output }),
		)!;
		const admission: WorkAttemptAdmission = {
			kind: "persona",
			row: { ...f.admission.row },
		};
		const result = f.database.transaction((tx) =>
			settleAttempt(
				f.database,
				tx,
				f.runtime.opRef,
				staged.version,
				f.closed,
				{ ...f.settlement, output, decision: "report" },
				admission,
			),
		)!;
		expect(result.runtime.decision).toBe("suppressed");
		expect(result.runtime.version).toBe(staged.version + 1);
		expect(result.runtime.settledAt).toBe(END);
		expect(f.database.work.laneJobJson(f.runtime.jobId)).toContain(END);
		expect(f.database.inbox.messageExists(f.runtime.reportId)).toBe(false);
		expect(f.database.outbox.rows()).toHaveLength(0);
	});

	test("silent persona report with durable quarantined_turn hold settles suppressed without chat fallback", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		f.database.transaction((tx) =>
			f.database.bindings.recordOwnedBinding(tx, {
				authority: f.authority,
				sessionId: PARENT_SESSION,
				originKey: originKey(LOOPBACK_ORIGIN),
				epoch: 0,
				repo: f.runtime.cwd,
			}),
		);
		const proof = {
			opRef: f.runtime.opRef,
			sessionId: SESSION,
			epoch: 0,
			observedAtMs: Date.parse(END),
			source: "turn.result" as const,
			attribution: "operation_ref" as const,
			fullness: "original" as const,
			clientRef: f.runtime.opRef,
			repo: f.runtime.cwd,
			terminalAt: Date.parse(END),
			contentVersion: 1 as const,
			byteLength: 8,
		};
		const output = { ...f.runtime.output, disposition: "silent" as const, knownSilence: proof, proof, excerpt: null };
		const staged = f.database.transaction((tx) =>
			updateAttempt(f.database, tx, f.runtime.opRef, 0, { terminal: f.settlement.terminal, output }),
		)!;
		const admission: WorkAttemptAdmission = {
			kind: "persona",
			row: { ...f.admission.row, body: "[lane a] lane ended with no text" },
			holdReason: "quarantined_turn",
		};
		const result = f.database.transaction((tx) =>
			settleAttempt(
				f.database,
				tx,
				f.runtime.opRef,
				staged.version,
				f.closed,
				{ ...f.settlement, output, decision: "report" },
				admission,
			),
		)!;
		expect(result.runtime.decision).toBe("suppressed");
		expect(result.runtime.output.knownSilence).toEqual(proof);
		expect(result.runtime.settledAt).toBe(END);
		expect(f.database.inbox.messageExists(f.runtime.reportId)).toBe(false);
		expect(f.database.outbox.rows()).toHaveLength(0);
	});

	test("settled silent report persists a base-readable schema-43 record", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		f.database.transaction((tx) =>
			f.database.bindings.recordOwnedBinding(tx, {
				authority: f.authority,
				sessionId: PARENT_SESSION,
				originKey: originKey(LOOPBACK_ORIGIN),
				epoch: 0,
				repo: f.runtime.cwd,
			}),
		);
		const proof = {
			opRef: f.runtime.opRef,
			sessionId: SESSION,
			epoch: 0,
			observedAtMs: Date.parse(END),
			source: "turn.result" as const,
			attribution: "operation_ref" as const,
			fullness: "original" as const,
			clientRef: f.runtime.opRef,
			repo: f.runtime.cwd,
			terminalAt: Date.parse(END),
			contentVersion: 1 as const,
			byteLength: 8,
		};
		const output = { ...f.runtime.output, disposition: "silent" as const, knownSilence: proof, proof, excerpt: null };
		const staged = f.database.transaction((tx) =>
			updateAttempt(f.database, tx, f.runtime.opRef, 0, { terminal: f.settlement.terminal, output }),
		)!;
		const admission: WorkAttemptAdmission = {
			kind: "persona",
			row: { ...f.admission.row, body: "[lane a] lane ended with no text" },
		};
		const result = f.database.transaction((tx) =>
			settleAttempt(
				f.database,
				tx,
				f.runtime.opRef,
				staged.version,
				f.closed,
				{ ...f.settlement, output, decision: "report" },
				admission,
			),
		)!;
		expect(result.runtime.decision).toBe("reported");
		expect(result.runtime.output).toMatchObject({
			disposition: "unavailable",
			knownSilence: null,
			reportedSilence: true,
			proof,
		});
		expect(f.database.inbox.messageExists(f.runtime.reportId)).toBe(true);
		const row = f.raw.query("SELECT record_json FROM work_attempt_runtime WHERE op_ref = ?").get(f.runtime.opRef) as {
			record_json: string;
		};
		const persisted = JSON.parse(row.record_json) as WorkAttemptRuntime;
		// Base schema-43 validation rules that must remain satisfied on the same DB.
		expect(persisted.parent).not.toBeNull();
		expect(!["reported", "fallback"].includes(persisted.decision) || persisted.output.knownSilence === null).toBe(true);
		expect(persisted.output.disposition !== "silent" || persisted.output.knownSilence !== null).toBe(true);
		expect(persisted.decision !== "suppressed" || persisted.output.knownSilence !== null).toBe(true);
		const reopened = await Store.open(f.path);
		handles.push(reopened);
		expect(reopened.work.workAttemptGet(f.runtime.opRef)).toEqual(result.runtime);
	});

	test("output claims persist three-read budget; stale/wrong proof and oversized excerpt fail closed", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		let runtime = f.database.transaction((tx) =>
			updateAttempt(f.database, tx, f.runtime.opRef, 0, { terminal: f.settlement.terminal }),
		)!;
		for (let reads = 1; reads <= 3; reads++)
			runtime = f.database.transaction((tx) =>
				updateAttempt(f.database, tx, runtime.opRef, runtime.version, {
					output: { ...runtime.output, reads, nextReadAt: END },
				}),
			)!;
		expect(runtime.output.reads).toBe(3);
		expect(() =>
			f.database.transaction((tx) =>
				updateAttempt(f.database, tx, runtime.opRef, runtime.version, { output: { ...runtime.output, reads: 4 } }),
			),
		).toThrow();
		expect(() =>
			f.database.transaction((tx) =>
				updateAttempt(f.database, tx, runtime.opRef, runtime.version, { output: { ...runtime.output, reads: 0 } }),
			),
		).toThrow();
		expect(() =>
			f.database.transaction((tx) =>
				updateAttempt(f.database, tx, runtime.opRef, runtime.version, {
					output: { ...runtime.output, excerpt: "界".repeat(1000) },
				}),
			),
		).toThrow();
		expect(() =>
			f.database.transaction((tx) =>
				updateAttempt(f.database, tx, runtime.opRef, runtime.version, {
					output: {
						...runtime.output,
						knownSilence: {
							opRef: "gw-other",
							sessionId: SESSION,
							epoch: 0,
							observedAtMs: Date.parse(END),
							source: "turn.result",
							attribution: "operation_ref",
							fullness: "original",
							clientRef: runtime.opRef,
							repo: "/work",
							terminalAt: Date.parse(END),
							contentVersion: 1,
							byteLength: 8,
						},
					},
				}),
			),
		).toThrow();
	});

	for (const refusalCode of [
		"busy",
		"steer_refused",
		"invalid_params",
		"not_running",
		"no_active_turn",
		"client_ref_conflict",
		"session_not_found",
		"sdk_refused",
	]) {
		test(`send rejection persists validated refusal diagnostic ${refusalCode}`, async () => {
			const f = await fixture();
			f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
			const terminal = { kind: "local" as const, observedAt: END, reasonCode: "send_rejected", refusalCode };
			const staged = f.database.transaction((tx) => updateAttempt(f.database, tx, f.runtime.opRef, 0, { terminal }))!;
			expect(f.database.work.workAttemptGet(staged.opRef)?.terminal).toEqual(terminal);
			const closed = closeAttempt({
				record: f.record,
				opRef: staged.opRef,
				endState: "failed",
				errorCode: "send_rejected",
				endedAt: END,
			});
			expect(
				f.database.transaction((tx) =>
					settleAttempt(
						f.database,
						tx,
						staged.opRef,
						staged.version,
						closed,
						{ ...f.settlement, terminal },
						f.admission,
					),
				)?.runtime.decision,
			).toBe("fallback");
			const reopened = await Store.open(f.path);
			handles.push(reopened);
			expect(reopened.work.workAttemptGet(staged.opRef)?.terminal).toEqual(terminal);
			expect(parseLaneJobRecord(reopened.work.laneJobJson(staged.jobId)!).attempts[0]?.endState).toBe("failed");
		});
	}

	test("refusal diagnostics reject unsafe values and non-rejection terminal evidence", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		const terminal = { kind: "local" as const, observedAt: END, reasonCode: "send_rejected", refusalCode: "busy" };
		for (const invalid of [
			...["unknown", "Busy", "busy\n", "", "private diagnostic", null, 7, {}].map((refusalCode) => ({
				...terminal,
				refusalCode: refusalCode as string,
			})),
			{ ...terminal, reasonCode: "session_dead" },
			{ ...terminal, status: f.settlement.terminal!.status },
			{ ...terminal, kind: "broker" as const, status: f.settlement.terminal!.status },
		]) {
			expect(() =>
				f.database.transaction((tx) => updateAttempt(f.database, tx, f.runtime.opRef, 0, { terminal: invalid })),
			).toThrow(WorkAttemptStateError);
			expect(f.database.work.workAttemptGet(f.runtime.opRef)).toEqual(f.runtime);
		}
	});

	test("refusal diagnostic is immutable once terminal evidence is recorded", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		const terminal = { kind: "local" as const, observedAt: END, reasonCode: "send_rejected", refusalCode: "busy" };
		const staged = f.database.transaction((tx) => updateAttempt(f.database, tx, f.runtime.opRef, 0, { terminal }))!;
		for (const refusalCode of ["steer_refused", "sdk_refused", undefined]) {
			expect(() =>
				f.database.transaction((tx) =>
					updateAttempt(f.database, tx, staged.opRef, staged.version, { terminal: { ...terminal, refusalCode } }),
				),
			).toThrow(WorkAttemptStateError);
			expect(f.database.work.workAttemptGet(staged.opRef)).toEqual(staged);
		}
	});

	test("terminal evidence is write-once except a proven missing-to-present receipt (#248)", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		const missing = {
			kind: "broker" as const,
			observedAt: END,
			reasonCode: "terminal_missing_receipt",
			status: {
				status: "terminal_ok" as const,
				receiptState: "missing" as const,
				clientRef: f.runtime.opRef,
				terminalAt: Date.parse(END),
				outcome: { reason: "end_turn" },
			},
		};
		const present = {
			...missing,
			reasonCode: "end_turn",
			status: { ...missing.status, receiptState: "present" as const },
		};
		const runtime = f.database.transaction((tx) =>
			updateAttempt(f.database, tx, f.runtime.opRef, 0, { terminal: missing }),
		)!;
		const proof = {
			opRef: f.runtime.opRef,
			sessionId: SESSION,
			epoch: 0,
			observedAtMs: Date.parse(END),
			source: "turn.result" as const,
			attribution: "operation_ref" as const,
			fullness: "original" as const,
			clientRef: f.runtime.opRef,
			repo: "/work",
			terminalAt: Date.parse(END),
			contentVersion: 1 as const,
			byteLength: 8,
		};
		const available = { ...runtime.output, disposition: "available" as const, excerpt: "PR ready", proof };
		// No proven body: the receipt cannot be upgraded.
		expect(() =>
			f.database.transaction((tx) =>
				updateAttempt(f.database, tx, runtime.opRef, runtime.version, { terminal: present }),
			),
		).toThrow();
		// Any other terminal rewrite remains forbidden, even with a proven body.
		expect(() =>
			f.database.transaction((tx) =>
				updateAttempt(f.database, tx, runtime.opRef, runtime.version, {
					terminal: { ...present, status: { ...present.status, outcome: { reason: "refusal" } } },
					output: available,
				}),
			),
		).toThrow();
		const upgraded = f.database.transaction((tx) =>
			updateAttempt(f.database, tx, runtime.opRef, runtime.version, {
				terminal: present,
				output: available,
			}),
		)!;
		expect(upgraded.terminal).toEqual(present);
		// present never regresses to missing.
		expect(() =>
			f.database.transaction((tx) =>
				updateAttempt(f.database, tx, upgraded.opRef, upgraded.version, { terminal: missing }),
			),
		).toThrow();
	});

	test("corrupt runtime projection or history throws rather than returning empty", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		f.raw.query("UPDATE work_attempt_runtime SET version = 8 WHERE op_ref = ?").run(f.runtime.opRef);
		expect(() => f.database.work.workAttemptGet(f.runtime.opRef)).toThrow(WorkAttemptStateError);
		expect(() => f.database.work.workAttemptOpen()).toThrow(WorkAttemptStateError);
		f.raw.query("UPDATE work_attempt_runtime SET version = 0, record_json = '{' WHERE op_ref = ?").run(f.runtime.opRef);
		expect(() => f.database.work.workAttemptOpenByLane(f.runtime.laneKey)).toThrow(WorkAttemptStateError);
	});

	test("run is response-only and final decisions cannot bypass settlement", async () => {
		const f = await fixture();
		expect(() =>
			f.database.transaction((tx) => prepareAttempt(f.database, tx, { ...f.runtime, mode: "run" }, f.record)),
		).toThrow();
		const runtime = { ...f.runtime, mode: "run" as const, parent: null };
		f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record));
		expect(() =>
			f.database.transaction((tx) => updateAttempt(f.database, tx, runtime.opRef, 0, f.settlement)),
		).toThrow();
		expect(() =>
			f.database.transaction((tx) =>
				settleAttempt(f.database, tx, runtime.opRef, 0, f.closed, f.settlement, f.admission),
			),
		).toThrow();
		const patch = { ...f.settlement, decision: "no_target" as const };
		expect(() =>
			f.database.transaction((tx) => settleAttempt(f.database, tx, runtime.opRef, 0, f.closed, patch, f.admission)),
		).toThrow();
		expect(
			f.database.transaction((tx) => settleAttempt(f.database, tx, runtime.opRef, 0, f.closed, patch))?.runtime
				.decision,
		).toBe("no_target");
		expect(f.database.outbox.rows()).toHaveLength(0);
	});

	test("wake_unaccepted validator rejects fabricated upstream decisions", async () => {
		for (const decision of ["reported", "fallback", "no_target", "suppressed"] as const) {
			const f = await fixture();
			const linkedId = seedLinkedWakeReport(f, {
				originKey: originKey(LOOPBACK_ORIGIN),
				origin: LOOPBACK_ORIGIN,
			});
			const runtime = { ...f.runtime, wakeReportId: linkedId };
			f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record));
			const terminal = { kind: "local" as const, observedAt: END, reasonCode: "session_dead" };
			const invalid = {
				...runtime,
				parent: decision === "no_target" ? null : runtime.parent,
				version: 1,
				terminal,
				output: { ...runtime.output, disposition: "unavailable" as const },
				decision,
				settledAt: END,
			};
			f.raw
				.query("UPDATE work_attempt_runtime SET record_json = ?, version = 1, settled_at = ? WHERE op_ref = ?")
				.run(JSON.stringify(invalid), END, runtime.opRef);
			expect(() => f.database.work.workAttemptGet(runtime.opRef)).toThrow(WorkAttemptStateError);
		}

		const noLink = await fixture();
		noLink.database.transaction((tx) => prepareAttempt(noLink.database, tx, noLink.runtime, noLink.record));
		const noLinkInvalid = {
			...noLink.runtime,
			version: 1,
			terminal: { kind: "local" as const, observedAt: END, reasonCode: "session_dead" },
			output: { ...noLink.runtime.output, disposition: "unavailable" as const },
			decision: "wake_unaccepted" as const,
			settledAt: END,
		};
		noLink.raw
			.query("UPDATE work_attempt_runtime SET record_json = ?, version = 1, settled_at = ? WHERE op_ref = ?")
			.run(JSON.stringify(noLinkInvalid), END, noLink.runtime.opRef);
		expect(() => noLink.database.work.workAttemptGet(noLink.runtime.opRef)).toThrow(WorkAttemptStateError);
	});

	test("wake_unaccepted settles only the linked child transition", async () => {
		for (const [root, reasonCode, expectedState] of [
			[{ originKey: originKey(LOOPBACK_ORIGIN), origin: LOOPBACK_ORIGIN }, "send_rejected", "fallback"],
			[null, "send_rejected", "undeliverable"],
			[{ originKey: originKey(LOOPBACK_ORIGIN), origin: LOOPBACK_ORIGIN }, "session_dead", "held"],
		] as const) {
			const f = await fixture();
			const linkedId = seedLinkedWakeReport(f, root);
			const runtime = { ...f.runtime, parent: null, wakeReportId: linkedId };
			f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record));
			const terminal = { kind: "local" as const, observedAt: END, reasonCode };
			const staged = f.database.transaction((tx) =>
				updateAttempt(f.database, tx, runtime.opRef, 0, {
					terminal,
					output: { ...runtime.output, disposition: "unavailable" },
				}),
			)!;
			const closed = closeAttempt({
				record: f.record,
				opRef: runtime.opRef,
				endState: reasonCode === "send_rejected" ? "failed" : "terminal_uncertain",
				errorCode: reasonCode,
				endedAt: END,
			});
			const result = f.database.transaction((tx) =>
				settleAttempt(f.database, tx, staged.opRef, staged.version, closed, {
					terminal,
					output: staged.output,
					decision: "wake_unaccepted",
					settledAt: END,
				}),
			);
			expect(result?.runtime.decision).toBe("wake_unaccepted");
			expect(f.database.work.workAttemptGet(runtime.opRef)?.decision).toBe("wake_unaccepted");
			expect(f.database.inbox.turnRow(runtime.opRef)).toBeUndefined();
			expect(f.raw.query("SELECT 1 FROM lane_reports WHERE child_op_ref = ?").get(runtime.opRef)).toBeNull();
			expect(f.database.outbox.rows().some((row) => row.delivery_id === runtime.deliveryId)).toBe(false);
			const child = f.database.work.laneReportGet(linkedId)!;
			expect(child.state).toBe(expectedState);
			if (expectedState === "fallback") {
				const childDeliveryId = workAttemptDeliveryId(
					f.database.instanceId,
					`lanejob-${Buffer.from("child", "utf8").toString("hex")}`,
					"gw-child-op",
				);
				expect(result?.childFallback?.deliveryId).toBe(childDeliveryId);
				expect(f.database.outbox.rows()).toMatchObject([
					{ delivery_id: childDeliveryId, turn_id: "gw-child-op", origin_key: originKey(LOOPBACK_ORIGIN) },
				]);
			} else {
				expect(result?.childFallback).toBeUndefined();
				expect(f.database.outbox.rows()).toHaveLength(0);
			}
			if (expectedState === "held") expect(child.hold_reason).toBe("wake_acceptance_uncertain");
		}
	});

	test("wake_unaccepted fails closed without a child runtime for visible and unvalidated reason-prefixed silent reports", async () => {
		for (const body of [
			"[lane child] completed: child output",
			"[lane child] attempt_ended: refusal: [SILENT] private prose",
		]) {
			const f = await fixture();
			const linkedId = seedLinkedWakeReport(
				f,
				{ originKey: originKey(LOOPBACK_ORIGIN), origin: LOOPBACK_ORIGIN },
				false,
			);
			f.raw.query("UPDATE lane_reports SET body = ? WHERE report_id = ?").run(body, linkedId);
			const runtime = { ...f.runtime, parent: null, wakeReportId: linkedId };
			f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record));
			const terminal = { kind: "local" as const, observedAt: END, reasonCode: "send_rejected" };
			const staged = f.database.transaction((tx) =>
				updateAttempt(f.database, tx, runtime.opRef, 0, {
					terminal,
					output: { ...runtime.output, disposition: "unavailable" },
				}),
			)!;
			const closed = closeAttempt({
				record: f.record,
				opRef: runtime.opRef,
				endState: "failed",
				errorCode: "send_rejected",
				endedAt: END,
			});
			const result = f.database.transaction((tx) =>
				settleAttempt(f.database, tx, staged.opRef, staged.version, closed, {
					terminal,
					output: staged.output,
					decision: "wake_unaccepted",
					settledAt: END,
				}),
			);
			expect(result?.runtime.decision).toBe("wake_unaccepted");
			expect(f.database.work.laneReportGet(linkedId)?.state).toBe("undeliverable");
			expect(result?.childFallback).toBeUndefined();
			expect(f.database.outbox.rows()).toHaveLength(0);
		}
	});

	test("disposed wake source settles undeliverable without public fallback", async () => {
		const f = await fixture();
		const linkedId = seedLinkedWakeReport(f, {
			originKey: originKey(LOOPBACK_ORIGIN),
			origin: LOOPBACK_ORIGIN,
		});
		const childJobId = `lanejob-${Buffer.from("child", "utf8").toString("hex")}`;
		const childRecord = {
			...createLaneJobRecord({
				jobId: childJobId,
				branch: "main",
				worktreePath: "/child",
				now: () => new Date(START),
			}),
			state: "disposed" as const,
		};
		f.database.transaction((tx) =>
			f.database.work.putLaneJob(tx, {
				...childRecord,
				laneKey: "work-child",
				json: JSON.stringify(childRecord),
			}),
		);
		const runtime = { ...f.runtime, wakeReportId: linkedId };
		f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record));
		const closed = closeAttempt({
			record: f.record,
			opRef: runtime.opRef,
			endState: "failed",
			errorCode: "send_rejected",
			endedAt: END,
		});
		const result = f.database.transaction((tx) =>
			settleAttempt(f.database, tx, runtime.opRef, 0, closed, {
				terminal: { kind: "local", observedAt: END, reasonCode: "send_rejected" },
				output: { ...runtime.output, disposition: "unavailable" },
				decision: "wake_unaccepted",
				settledAt: END,
			}),
		);
		expect(result?.runtime.decision).toBe("wake_unaccepted");
		expect(result?.childFallback).toBeUndefined();
		expect(f.database.work.laneReportGet(linkedId)).toMatchObject({
			state: "undeliverable",
			claim_kind: null,
			claim_ref: null,
		});
		expect(f.database.outbox.rows()).toHaveLength(0);
	});

	test("accepted wake consumes its child and reports normally to its inherited persona", async () => {
		const f = await fixture();
		const root = { originKey: originKey(LOOPBACK_ORIGIN), origin: LOOPBACK_ORIGIN };
		const linkedId = seedLinkedWakeReport(f, root);
		const personaSessionId = crypto.randomUUID();
		expect(
			f.database.transaction((tx) =>
				f.database.bindings.recordOwnedBinding(tx, {
					authority: f.authority,
					sessionId: personaSessionId,
					originKey: root.originKey,
					epoch: 0,
					repo: "/work",
				}),
			),
		).toBe(true);
		const runtime = { ...f.runtime, wakeReportId: linkedId };
		f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record));
		const accepted = f.database.transaction((tx) =>
			updateAttempt(f.database, tx, runtime.opRef, 0, {
				sendPhase: "accepted",
				sendEvidence: { source: "receipt", observedAt: START },
			}),
		)!;
		expect(f.database.work.laneReportGet(linkedId)?.state).toBe("consumed");
		const result = f.database.transaction((tx) =>
			settleAttempt(f.database, tx, accepted.opRef, accepted.version, f.closed, f.settlement, f.admission),
		)!;
		expect(result.runtime.decision).toBe("reported");
		expect(f.database.work.laneReportGet(linkedId)?.consumed_op_ref).toBe(runtime.opRef);
		expect(f.database.inbox.pendingOldest(root.originKey)).toMatchObject({
			message_id: runtime.reportId,
			source: "lane_report",
		});
		expect(result.childFallback).toBeUndefined();
		expect(f.database.outbox.rows()).toHaveLength(0);
	});
	test("wake with proven output and missing receipt is accepted and reports normally", async () => {
		const f = await fixture();
		const root = { originKey: originKey(LOOPBACK_ORIGIN), origin: LOOPBACK_ORIGIN };
		const linkedId = seedLinkedWakeReport(f, root);
		const personaSessionId = crypto.randomUUID();
		f.database.transaction((tx) =>
			f.database.bindings.recordOwnedBinding(tx, {
				authority: f.authority,
				sessionId: personaSessionId,
				originKey: root.originKey,
				epoch: 0,
				repo: "/work",
			}),
		);
		const runtime = { ...f.runtime, wakeReportId: linkedId };
		f.database.transaction((tx) => prepareAttempt(f.database, tx, runtime, f.record));
		const proof = {
			opRef: runtime.opRef,
			sessionId: runtime.sessionId,
			epoch: runtime.epoch,
			observedAtMs: Date.parse(END),
			source: "turn.result" as const,
			attribution: "operation_ref" as const,
			fullness: "original" as const,
			clientRef: runtime.opRef,
			repo: runtime.cwd,
			terminalAt: Date.parse(END),
			contentVersion: 1 as const,
			byteLength: Buffer.byteLength("proven wake output"),
		};
		const provenOutput = {
			...runtime.output,
			disposition: "available" as const,
			excerpt: "proven wake output",
			proof,
		};
		const accepted = f.database.transaction((tx) =>
			updateAttempt(f.database, tx, runtime.opRef, 0, { output: provenOutput }),
		)!;
		expect(accepted.sendPhase).toBe("prepared");
		expect(f.database.work.laneReportGet(linkedId)?.state).toBe("consumed");
		const patch = {
			...f.settlement,
			output: { ...provenOutput, disposition: "unavailable" as const, excerpt: null },
			decision: "report" as const,
		};
		const result = f.database.transaction((tx) =>
			settleAttempt(f.database, tx, accepted.opRef, accepted.version, f.closed, patch, f.admission),
		)!;
		expect(result.runtime.decision).toBe("reported");
		expect(result.runtime.output.proof).toEqual(proof);
		expect(f.database.work.laneReportGet(linkedId)?.consumed_op_ref).toBe(runtime.opRef);
		expect(f.database.inbox.pendingOldest(root.originKey)).toMatchObject({
			message_id: runtime.reportId,
			source: "lane_report",
		});
	});
	test("wrong bound identity and history cannot be prepared", async () => {
		const f = await fixture();
		expect(() =>
			f.database.transaction((tx) => prepareAttempt(f.database, tx, { ...f.runtime, epoch: 1 }, f.record)),
		).toThrow();
		expect(() =>
			f.database.transaction((tx) => prepareAttempt(f.database, tx, { ...f.runtime, cwd: "/different" }, f.record)),
		).toThrow();
		expect(() =>
			f.database.transaction((tx) =>
				prepareAttempt(f.database, tx, { ...f.runtime, deliveryId: "arbitrary" }, f.record),
			),
		).toThrow();
		expect(f.database.work.workAttemptOpen()).toHaveLength(0);
		expect(f.database.work.laneJobJson(f.runtime.jobId)).toBeUndefined();
	});

	test("v24 migration rewrites a quarantined v23 runtime and restores quarantine triggers", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		const settled = f.database.transaction((tx) =>
			settleAttempt(f.database, tx, f.runtime.opRef, 0, f.closed, f.settlement, f.admission),
		)!;
		expect(settled.runtime.decision).toBe("fallback");
		const targetAuthority = {
			canonicalAgentDir: join(f.path, "..", "target-agent"),
			identity: "target-broker",
		};
		f.database.transaction((tx) =>
			f.database.bindings.cutoverBrokerAuthority(tx, {
				expectedAuthority: f.authority,
				targetAuthority,
				evidence: "test v23 quarantine migration",
				disposition: "quarantine",
			}),
		);
		const current = f.database.work.workAttemptGet(f.runtime.opRef)!;
		const legacy: Record<string, unknown> = {
			...current,
			target: current.parent?.kind === "persona" ? current.parent.origin : null,
			decision: "enqueued",
		};
		delete legacy.parent;
		delete legacy.reportId;
		delete legacy.wakeReportId;
		delete legacy.noticeHash;
		f.raw.exec(
			"DROP TRIGGER work_attempt_runtime_quarantine_update; DROP TRIGGER work_attempt_runtime_quarantine_delete;",
		);
		f.raw
			.query("UPDATE work_attempt_runtime SET record_json = ? WHERE op_ref = ?")
			.run(JSON.stringify(legacy), f.runtime.opRef);
		f.raw.exec(`
			CREATE TRIGGER work_attempt_runtime_quarantine_update BEFORE UPDATE ON work_attempt_runtime
			WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
			BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
			CREATE TRIGGER work_attempt_runtime_quarantine_delete BEFORE DELETE ON work_attempt_runtime
			WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
			BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
		`);
		f.raw.exec(
			"DROP TABLE lane_reports; ALTER TABLE inbound_messages DROP COLUMN source; ALTER TABLE monitors DROP COLUMN publication_json; DELETE FROM schema_migrations WHERE version >= 24",
		);

		const migrated = await Store.open(f.path);
		handles.push(migrated);
		expect(migrated.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(migrated.work.workAttemptGet(f.runtime.opRef)).toMatchObject({
			decision: "fallback",
			parent: { kind: "persona", origin: LOOPBACK_ORIGIN, originKey: originKey(LOOPBACK_ORIGIN) },
			reportId: workAttemptReportId(migrated.instanceId, f.runtime.jobId, f.runtime.opRef),
			wakeReportId: null,
			noticeHash: null,
		});
		const triggers = new Set(
			f.raw
				.query<{ name: string }, []>("SELECT name FROM sqlite_master WHERE type = 'trigger'")
				.all()
				.map((row) => row.name),
		);
		expect(triggers.has("work_attempt_runtime_quarantine_update")).toBe(true);
		expect(triggers.has("work_attempt_runtime_quarantine_delete")).toBe(true);
		expect(() =>
			f.raw.query("UPDATE work_attempt_runtime SET version = version + 1 WHERE op_ref = ?").run(f.runtime.opRef),
		).toThrow();
	});

	test("v24 corrupt runtime migration rolls schema changes back", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));
		f.raw.exec(
			"DROP TABLE lane_reports; ALTER TABLE inbound_messages DROP COLUMN source; ALTER TABLE monitors DROP COLUMN publication_json; DELETE FROM schema_migrations WHERE version >= 24",
		);
		f.raw.query("UPDATE work_attempt_runtime SET record_json = '{' WHERE op_ref = ?").run(f.runtime.opRef);
		await expect(Store.open(f.path)).rejects.toBeInstanceOf(DatabaseStartupError);
		expect(f.database.schemaVersion).toBe(23);
		expect(f.raw.query("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'lane_reports'").get()).toBeNull();
		expect(
			f.raw
				.query<{ name: string }, []>("PRAGMA table_info(inbound_messages)")
				.all()
				.some((row) => row.name === "source"),
		).toBe(false);
	});
	test("v35 migration adds awaiting_checks and restores lane-job quarantine triggers", async () => {
		const f = await fixture();
		f.database.transaction((tx) =>
			f.database.work.putLaneJob(tx, { ...f.record, laneKey: f.runtime.laneKey, json: JSON.stringify(f.record) }),
		);
		f.raw.exec(`
CREATE TABLE lane_jobs_v34 (
	job_id TEXT PRIMARY KEY,
	lane_key TEXT NOT NULL UNIQUE,
	branch TEXT NOT NULL,
	worktree_path TEXT NOT NULL,
	state TEXT NOT NULL CHECK(state IN ('running','attempt_ended','awaiting_operator','stalled','done','aborted')),
	record_json TEXT NOT NULL,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
INSERT INTO lane_jobs_v34 SELECT * FROM lane_jobs;
DROP TABLE lane_jobs;
ALTER TABLE lane_jobs_v34 RENAME TO lane_jobs;
CREATE TRIGGER lane_jobs_quarantine_update BEFORE UPDATE ON lane_jobs
	WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
	BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
CREATE TRIGGER lane_jobs_quarantine_delete BEFORE DELETE ON lane_jobs
	WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
	BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
INSERT INTO broker_quarantine (kind, subject_id, cutover_id) VALUES ('work', '${f.record.jobId}', 'cutover-v35');
ALTER TABLE monitors DROP COLUMN publication_json;
DELETE FROM schema_migrations WHERE version > 34;
`);

		const migrated = await Store.open(f.path);
		handles.push(migrated);
		expect(migrated.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(migrated.work.laneJobJson(f.record.jobId)).toBe(JSON.stringify(f.record));
		expect(() =>
			f.raw.query("UPDATE lane_jobs SET updated_at = ? WHERE job_id = ?").run(END, f.record.jobId),
		).toThrow();
		expect(() => f.raw.query("DELETE FROM lane_jobs WHERE job_id = ?").run(f.record.jobId)).toThrow();
		const syntheticOpRef = "gw-checks-a-abababababab";
		f.raw
			.query(
				"INSERT INTO lane_reports (report_id, parent_name, child_name, child_op_ref, body, root_json, state, claim_kind, claim_ref, claim_target_op_ref, claim_seq, hold_reason, consumed_op_ref, created_at, updated_at) VALUES (?, ?, ?, ?, ?, NULL, 'pending', NULL, NULL, NULL, 0, NULL, NULL, ?, ?)",
			)
			.run(`lane-report-${"a".repeat(64)}`, "parent", "a", syntheticOpRef, "checks passed", END, END);
		expect(migrated.work.readOpenWorkRows("replayable").laneReports).toEqual([]);
		expect(migrated.work.readOpenWorkRows("quarantined").laneReports).toMatchObject([
			{ child_name: "a", cutover_id: "cutover-v35", state: "pending" },
		]);
		f.raw
			.query(
				"INSERT INTO lane_jobs (job_id, lane_key, branch, worktree_path, state, record_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
			)
			.run(
				"lanejob-awaiting-checks",
				"work/task/awaiting-checks",
				"fix/awaiting-checks",
				f.runtime.cwd,
				"awaiting_checks",
				"{}",
				END,
				END,
			);
	});
	test("v21 migration preserves historical open history and adopts without parent", async () => {
		const f = await fixture();
		f.database.transaction((tx) =>
			f.database.work.putLaneJob(tx, { ...f.record, laneKey: f.runtime.laneKey, json: JSON.stringify(f.record) }),
		);
		// Preserve the fixture's explicit provenance while replaying v21 through v26.
		// Restoring a snapshot is not initialization/adoption of a populated database.
		f.raw.exec(`CREATE TEMP TABLE saved_authority AS SELECT * FROM broker_authority;
			CREATE TEMP TABLE saved_bindings AS SELECT * FROM broker_owned_bindings;`);
		for (const table of ["inbound_messages", "lane_jobs", "work_attempt_runtime", "monitor_events", "authored_outputs"])
			for (const action of ["update", "delete"]) f.raw.exec(`DROP TRIGGER ${table}_quarantine_${action}`);
		for (const table of ["broker_owned_bindings", "broker_cutovers", "broker_quarantine", "broker_retired_sessions"])
			for (const action of ["update", "delete"]) f.raw.exec(`DROP TRIGGER ${table}_immutable_${action}`);
		for (const table of [
			"broker_authority",
			"broker_owned_bindings",
			"broker_tail_cursors",
			"broker_cutovers",
			"broker_quarantine",
			"broker_retired_sessions",
		])
			f.raw.exec(`DROP TABLE ${table}`);
		f.raw.exec(`
ALTER TABLE memory_intents DROP COLUMN quarantine_reason;
ALTER TABLE memory_intents DROP COLUMN attempts;
DROP TABLE work_attempt_runtime;
ALTER TABLE inbound_messages DROP COLUMN source;
DROP TABLE lane_reports;
ALTER TABLE monitors DROP COLUMN publication_json;
DELETE FROM schema_migrations WHERE version >= 21;
`);
		const migrated = await Store.open(f.path);
		handles.push(migrated);
		f.raw.exec(`INSERT INTO broker_authority SELECT * FROM saved_authority;
			INSERT INTO broker_owned_bindings SELECT * FROM saved_bindings;
			DROP TABLE saved_authority;
			DROP TABLE saved_bindings;`);
		migrated.bindings.assertAuthority(f.authority);
		expect(migrated.bindings.assertOwnedSession(SESSION, f.runtime.cwd, f.authority)).toMatchObject({
			originKey: f.runtime.sessionKey,
			epoch: f.runtime.epoch,
		});
		expect(migrated.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(migrated.work.laneJobJson(f.runtime.jobId)).toBe(JSON.stringify(f.record));
		const historical = { ...f.runtime, mode: "historical" as const, sendPhase: "uncertain" as const, parent: null };
		migrated.transaction((tx) => prepareAttempt(migrated, tx, historical, f.record));
		expect(migrated.work.workAttemptGet(f.runtime.opRef)?.parent).toBeNull();
		expect(
			migrated.transaction((tx) =>
				settleAttempt(migrated, tx, f.runtime.opRef, 0, f.closed, { ...f.settlement, decision: "no_target" }),
			)?.runtime.decision,
		).toBe("no_target");
		expect(migrated.outbox.rows()).toHaveLength(0);
	});

	test("no-op update does not journal attempt_updated and does not bump version", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));

		// Attempt a no-op patch (all fields already set to same values)
		const patched = f.database.transaction((tx) => {
			const current = f.database.work.workAttemptGet(f.runtime.opRef)!;
			const patch: WorkAttemptPatch = {
				sendPhase: current.sendPhase,
				output: current.output,
			};
			return updateAttempt(f.database, tx, f.runtime.opRef, current.version, patch);
		});

		// No-op update should return the current runtime without bumping version
		expect(patched).toBeTruthy();
		expect(patched!.version).toBe(0);

		// No journal entry should be created for no-op update
		const journalEvents = f.raw
			.query<{ event_type: string }, [string]>(
				"SELECT event_type FROM work_journal WHERE entity = 'attempt' AND entity_key = ? ORDER BY seq",
			)
			.all(f.runtime.opRef)
			.map((row) => row.event_type);

		// Should only have the initial "attempt_started" event
		expect(journalEvents).toEqual(["attempt_started"]);
	});

	test("real field change journals attempt_updated and bumps version", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));

		// Attempt an actual update (changing a field)
		const patched = f.database.transaction((tx) => {
			const current = f.database.work.workAttemptGet(f.runtime.opRef)!;
			const patch: WorkAttemptPatch = {
				sendPhase: "accepted",
				sendEvidence: { source: "status", observedAt: START },
			};
			return updateAttempt(f.database, tx, f.runtime.opRef, current.version, patch);
		});

		// Update should succeed and bump version
		expect(patched).toBeTruthy();
		expect(patched!.version).toBe(1);
		expect(patched!.sendPhase).toBe("accepted");

		// Journal should have the acceptance event (not update, since this changes acceptance status)
		const journalEventsReal = f.raw
			.query<{ event_type: string }, [string]>(
				"SELECT event_type FROM work_journal WHERE entity = 'attempt' AND entity_key = ? ORDER BY seq",
			)
			.all(f.runtime.opRef)
			.map((row) => row.event_type);

		expect(journalEventsReal).toEqual(["attempt_started", "attempt_accepted"]);
	});

	test("stale expected version on no-op patch still conflicts", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));

		// First, bump the version with a real update
		f.database.transaction((tx) => {
			const current = f.database.work.workAttemptGet(f.runtime.opRef)!;
			const patch: WorkAttemptPatch = {
				sendPhase: "accepted",
				sendEvidence: { source: "status", observedAt: START },
			};
			updateAttempt(f.database, tx, f.runtime.opRef, current.version, patch);
		});

		// Now try a no-op update with the stale version (0, but current is 1)
		const patched = f.database.transaction((tx) => {
			const current = f.database.work.workAttemptGet(f.runtime.opRef)!;
			const patch: WorkAttemptPatch = {
				sendPhase: current.sendPhase,
			};
			// Use stale version
			return updateAttempt(f.database, tx, f.runtime.opRef, 0, patch);
		});

		// Should fail due to version mismatch
		expect(patched).toBeUndefined();
	});

	test("boot replay with no-op updates still reconstructs state correctly", async () => {
		const f = await fixture();
		f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));

		// Do some mixed updates: real changes and no-ops
		f.database.transaction((tx) => {
			let current = f.database.work.workAttemptGet(f.runtime.opRef)!;
			const realPatch: WorkAttemptPatch = {
				sendPhase: "accepted",
				sendEvidence: { source: "status", observedAt: START },
			};
			current = updateAttempt(f.database, tx, f.runtime.opRef, current.version, realPatch)!;

			// No-op update (should not journal)
			const noopPatch: WorkAttemptPatch = {
				sendPhase: current.sendPhase,
			};
			current = updateAttempt(f.database, tx, f.runtime.opRef, current.version, noopPatch) || current;

			// Another no-op update
			const anotherNoop: WorkAttemptPatch = {
				output: current.output,
			};
			updateAttempt(f.database, tx, f.runtime.opRef, current.version, anotherNoop);
		});

		// Store the runtime before wiping
		const beforeWipe = f.database.work.workAttemptGet(f.runtime.opRef)!;

		// Wipe the runtime table and replay from journal
		f.raw.exec("DELETE FROM work_attempt_runtime");
		const replayResult = f.database.replayJournal();
		expect(replayResult.attempts).toBe(1);

		// Verify replayed state matches what we had before
		const afterReplay = f.database.work.workAttemptGet(f.runtime.opRef)!;
		expect(afterReplay.version).toBe(beforeWipe.version);
		expect(afterReplay.sendPhase).toBe(beforeWipe.sendPhase);
		expect(afterReplay.sendEvidence).toEqual(beforeWipe.sendEvidence);
	});
});

test("sweep does not prune an undeliverable report without a durable retained receipt", async () => {
	const f = await fixture();
	f.database.transaction((tx) =>
		f.database.work.putLaneJob(tx, {
			...f.record,
			laneKey: f.runtime.laneKey,
			json: JSON.stringify(f.record),
		}),
	);
	const reportId = `lane-report-${"9".repeat(64)}`;
	const old = "2026-01-01T00:00:00.000Z";
	f.raw
		.query(
			"INSERT INTO lane_reports (report_id, parent_name, child_name, child_op_ref, body, root_json, state, claim_kind, claim_ref, claim_target_op_ref, claim_seq, hold_reason, consumed_op_ref, created_at, updated_at) VALUES (?, 'parent', 'a', 'gw-unpromoted-01hq00000000', 'PRIVATE unpromoted', NULL, 'undeliverable', NULL, NULL, NULL, 0, NULL, NULL, ?, ?)",
		)
		.run(reportId, old, old);
	const result = f.database.sweep(new Date("2026-12-01T00:00:00.000Z"), 100);
	expect(result.deleted.lane_reports).toBe(0);
	expect(f.database.work.laneReportGet(reportId)?.state).toBe("undeliverable");
});

test("#778: settles and validates force-retired attempt with operator_abandoned reason", async () => {
	const f = await fixture();
	f.database.transaction((tx) => prepareAttempt(f.database, tx, f.runtime, f.record));

	// Create terminal evidence with operator_abandoned reason
	const terminalWithAbandon: WorkAttemptTerminalEvidence = {
		kind: "local",
		observedAt: END,
		reasonCode: "operator_abandoned",
	};

	const settlement: WorkAttemptSettlement = {
		terminal: terminalWithAbandon,
		output: f.settlement.output,
		decision: "report",
		settledAt: END,
	};

	// Should not throw during settlement
	const result = f.database.transaction((tx) =>
		settleAttempt(f.database, tx, f.runtime.opRef, 0, f.closed, settlement, f.admission),
	);

	// Verify settlement succeeded
	expect(result).toBeDefined();
	// This fixture has no deliverable persona target, so the report settles as fallback
	expect(result?.runtime.decision).toBe("fallback");
	// Verify the terminal reason code is preserved
	expect(result?.runtime.terminal?.reasonCode).toBe("operator_abandoned");

	// Verify the runtime can be retrieved and validates
	const retrieved = f.database.work.workAttemptGet(f.runtime.opRef);
	expect(retrieved).toBeDefined();
	if (retrieved) {
		expect(retrieved.terminal?.reasonCode).toBe("operator_abandoned");
		// validateWorkRuntime is called internally when retrieving, so if we got here, validation passed
	}
});
