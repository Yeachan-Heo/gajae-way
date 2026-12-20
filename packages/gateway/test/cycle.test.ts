import { describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { encodeFrame, MAX_FRAME_BYTES } from "@gajae-gateway/protocol";
import {
	AGENT_DISK_MIN_FREE_BYTES,
	AGENT_DISK_MIN_FREE_RATIO,
	CYCLE_GATE_SINCE_META_PREFIX,
	cycleResponse,
	INBOUND_STARVATION_MS,
	MONITOR_TERMINAL_STREAK_THRESHOLD,
	observeAgentDisk,
	projectRuntimeCycle,
	RuntimeCycleProjector,
	type RuntimeCycleSources,
} from "../src/ops/cycle";
import { Store } from "../src/store";
import { type InboxReconciliationReceipt, inboxReconciliationKey } from "../src/store/groups/inbox";

const generatedAt = "2026-08-26T00:00:00.000Z";

function sources(overrides: Partial<RuntimeCycleSources> = {}): RuntimeCycleSources {
	const defaults: RuntimeCycleSources = {
		sessionRows: [],
		inboundCounts: new Map(),
		inboundPendingByOrigin: new Map(),
		oldestStarvedPendingMs: null,
		contextByOrigin: new Map(),
		contextDiff: {
			unread: 0,
			expired: 0,
			truncated: 0,
			omittedOldestAt: null,
			omittedNewestAt: null,
			floorAt: null,
		},
		inFlightInbound: 0,
		pendingInbound: 0,
		unknownInboundStates: [],
		deliveryCounts: new Map(),
		unknownDeliveryStates: [],
		unsettledByOrigin: new Map(),
		memoryIntents: new Map(),
		memoryGitIndexLock: null,
		monitorStages: new Map(),
		monitorFailures: [],
		monitorAuthoringLost: [],
		silentOrigins: [],
		inboxReconciliations: [],
		memoryClosing: false,
		instanceId: "test-instance",
		activeLanes: 0,
		maxLanes: 8,
		settledWorkOrigins: new Set(),
		latestCutoverAt: null,
		addressedSinceCutover: new Set(),
		agentDisk: null,
		laneDisk: {
			path: "/var/gajaeway/lanes",
			totalBytes: 0,
			reclaimableBytes: 0,
			filesystemFreeBytes: 1,
			filesystemTotalBytes: 2,
			dirtyAttemptEnded: 0,
			unprovenLandingAttemptEnded: 0,
			lowFreeDisk: false,
		},
		gjcVersion: undefined,
		monitorTerminalStreak: 0,
		brokerRespawnChurn: false,
		brokerExitRecord: undefined,
		brokerAgent: null,
		slo: { days: [], windows: [], ok: false },
	};
	const merged = { ...defaults, ...overrides };
	// Mirror the DB snapshot seam: the census total derives from the counts.
	return { ...merged, pendingInbound: overrides.pendingInbound ?? merged.inboundCounts.get("pending") ?? 0 };
}

const boundSession = {
	origin_key: "discord/dm/c1/peer=p1",
	origin_ref_json: JSON.stringify({ platform: "discord", kind: "dm", conversationId: "c1", peerId: "p1" }),
	gjc_session_id: "sess-1234567890abcdef",
	epoch: 3,
	created_at: "2026-08-01T00:00:00.000Z",
	last_activity_at: "2026-08-02T00:00:00.000Z",
	last_bootstrapped_epoch: 3,
	bootstrap_applied_at: "2026-08-01T00:01:00.000Z",
	bootstrap_sections_json: '["Current conversation metadata"]',
	bootstrap_byte_count: 512,
	bootstrap_truncated: 0,
	bootstrap_diagnostics_json: "[]",
};

describe("runtime cycle projection", () => {
	test("large reconciliation ledger is compacted only in the bounded cycle projection", async () => {
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-cycle-receipts-"));
		const path = join(directory, "gateway.db");
		const database = await Store.open(path);
		const receipt = (index: number, outcome: InboxReconciliationReceipt["outcome"]): InboxReconciliationReceipt => ({
			messageId: `message-${index.toString().padStart(5, "0")}`,
			originKey: `discord/dm/channel-${index % 30}/peer=user-${index % 30}`,
			opRef: `operation-${index}`,
			sourceEpoch: 3,
			checkedAt: new Date(Date.parse(generatedAt) + index * 1000).toISOString(),
			outcome,
			semanticCompletion: "unverified",
			reason: outcome === "held" ? "admission_unknown" : "exact_terminal_deliveries_confirmed",
			nextCheckAt: null,
			intervention:
				outcome === "held" ? "Inspect original operation; do not replay without non-admission proof." : null,
			owner: null,
			evidence: {
				sessionId: `session-${index % 30}`,
				turnState: "accepted",
				sendAttempted: true,
				promptJournalPresent: true,
				terminalDeliveryIds: outcome === "held" ? [] : [`delivery-${index}`],
			},
		});
		const save = (item: InboxReconciliationReceipt) =>
			database.core.metaSet(inboxReconciliationKey(item.messageId, item.sourceEpoch), JSON.stringify(item));
		try {
			database.transaction(() => {
				// Realistic multi-origin history, not an oversized synthetic single row.
				for (let index = 0; index < 10_000; index++) save(receipt(index, "delivered"));
				for (let index = 0; index < 120; index++) save(receipt(index, "held"));
			});
			const projector = new RuntimeCycleProjector(database, { queueDepth: 0 });
			const first = projector.project().inboxReconciliations;
			expect(first).toHaveLength(100);
			expect(first.every((item) => item.outcome === "held")).toBe(true);
			expect(first[0]).toEqual(receipt(119, "held"));
			expect(first[99]).toEqual(receipt(20, "held"));
			const cycle = projector.project();
			const id = '한글"';
			const single = cycleResponse(id, { ...cycle, inboxReconciliations: first.slice(0, 1) });
			const framePadding = MAX_FRAME_BYTES - Buffer.byteLength(JSON.stringify(single));
			const frame = cycleResponse(id + "x".repeat(framePadding), cycle);
			expect(frame.result.inboxReconciliations).toEqual(first.slice(0, 1));
			expect(Buffer.byteLength(encodeFrame(frame))).toBe(MAX_FRAME_BYTES + 1);
			expect(projector.project().inboxReconciliations).toEqual(first);
			database.transaction(() => {
				for (let index = 0; index < 120; index++) {
					save({ ...receipt(index, "held"), intervention: "증거 확인 ".repeat(200) });
				}
				// A single oversize unresolved item must not poison the projection or be deleted.
				save({ ...receipt(10_000, "held"), intervention: "証".repeat(64 * 1024) });
			});
			const bounded = projector.project().inboxReconciliations;
			expect(bounded.length).toBeGreaterThan(0);
			expect(bounded.length).toBeLessThan(100);
			expect(Buffer.byteLength(JSON.stringify(bounded))).toBeLessThanOrEqual(64 * 1024);
			expect(bounded[0]?.messageId).toBe(receipt(119, "held").messageId);
			expect(bounded.every((item) => item.intervention === "증거 확인 ".repeat(200))).toBe(true);
			database.sweep(new Date("2027-08-26T00:00:00.000Z"));
			expect(database.core.metaKeysInRange("inbox_reconciliation:", "inbox_reconciliation;")).toHaveLength(10_001);
			expect(database.core.metaGet(inboxReconciliationKey("message-10000", 3))).toBe(
				JSON.stringify({ ...receipt(10_000, "held"), intervention: "証".repeat(64 * 1024) }),
			);
			const reopened = await Store.openReadonly(path);
			try {
				expect(reopened.inbox.reconciliationReceipts()).toEqual([...bounded]);
			} finally {
				reopened.close();
			}
			// Include the array brackets in the cap; one extra byte omits the whole item.
			database.transaction((tx) => database.core.metaDeleteRange(tx, "inbox_reconciliation:", "inbox_reconciliation;"));
			const boundary = { ...receipt(0, "held"), intervention: "" };
			const padding = 64 * 1024 - Buffer.byteLength(JSON.stringify([boundary]));
			save({ ...boundary, intervention: "x".repeat(padding) });
			expect(Buffer.byteLength(JSON.stringify(database.inbox.reconciliationReceipts()))).toBe(64 * 1024);
			save({ ...boundary, intervention: "x".repeat(padding + 1) });
			expect(database.inbox.reconciliationReceipts()).toEqual([]);
			// Equal timestamps use stable keys; terminal history remains available after holds.
			const tied = { ...receipt(2, "requeued"), checkedAt: receipt(1, "delivered").checkedAt };
			save(tied);
			save(receipt(1, "delivered"));
			expect(database.inbox.reconciliationReceipts()).toEqual([receipt(1, "delivered"), tied]);
		} finally {
			database.close();
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("a gjc newer than the verified contract is a gate; verified and unknown versions are not", () => {
		expect(projectRuntimeCycle(sources({ gjcVersion: "0.24.0" }), generatedAt).gates).toContain(
			"gjc_unverified_version",
		);
		expect(projectRuntimeCycle(sources({ gjcVersion: "0.23.0" }), generatedAt).gates).not.toContain(
			"gjc_unverified_version",
		);
		expect(projectRuntimeCycle(sources({ gjcVersion: "0.21.0" }), generatedAt).gates).not.toContain(
			"gjc_unverified_version",
		);
		expect(projectRuntimeCycle(sources({ gjcVersion: "0.20.0" }), generatedAt).gates).not.toContain(
			"gjc_unverified_version",
		);
		expect(projectRuntimeCycle(sources({ gjcVersion: "0.19.3" }), generatedAt).gates).not.toContain(
			"gjc_unverified_version",
		);
		expect(projectRuntimeCycle(sources({ gjcVersion: undefined }), generatedAt).gates).not.toContain(
			"gjc_unverified_version",
		);
	});
	test("broker-agent drift is reported without gating, while missing authority blocks the cycle", () => {
		const agent = (
			status: "provisioned" | "unprovisioned" | "interrupted",
			state: "source_changed" | "missing_copy",
		) => ({
			status,
			provisionedAt: status === "provisioned" ? "2026-09-01T00:00:00.000Z" : null,
			genId: status === "provisioned" ? "generation-1" : null,
			source: status === "provisioned" ? "/operator/.gjc/agent" : null,
			entries: [{ name: "agent.db" as const, kind: "credentials", state }],
		});
		const changed = projectRuntimeCycle(sources({ brokerAgent: agent("provisioned", "source_changed") }), generatedAt);
		expect(changed.brokerAgent?.entries[0]?.state).toBe("source_changed");
		expect(changed.gates).not.toContain("broker_agent_unprovisioned");
		for (const status of ["unprovisioned", "interrupted"] as const) {
			expect(projectRuntimeCycle(sources({ brokerAgent: agent(status, "missing_copy") }), generatedAt).gates).toContain(
				"broker_agent_unprovisioned",
			);
		}
		expect(
			projectRuntimeCycle(sources({ brokerAgent: agent("provisioned", "missing_copy") }), generatedAt).gates,
		).toContain("broker_agent_unprovisioned");
	});

	// Issue #15: the GJC agent directory grew to 70+ GB with no reaper; the
	// gateway must surface the disk-full cliff before session creation fails.
	test("agent-directory disk headroom below the floor or unobservable is a gate", () => {
		const total = 400 * 1024 ** 3;
		const path = "/home/operator/.gjc/agent";
		const healthy = projectRuntimeCycle(
			sources({ agentDisk: { path, freeBytes: 160 * 1024 ** 3, totalBytes: total } }),
			generatedAt,
		);
		expect(healthy.gates).toEqual([]);
		expect(healthy.agentDisk).toEqual({ path, freeBytes: 160 * 1024 ** 3, totalBytes: total });
		const ratioFloor = Math.ceil(total * AGENT_DISK_MIN_FREE_RATIO);
		const atFloor = projectRuntimeCycle(
			sources({ agentDisk: { path, freeBytes: ratioFloor, totalBytes: total } }),
			generatedAt,
		);
		expect(atFloor.gates).toEqual([]);
		const lowRatio = projectRuntimeCycle(
			sources({ agentDisk: { path, freeBytes: ratioFloor - 1, totalBytes: total } }),
			generatedAt,
		);
		expect(lowRatio.gates).toEqual(["agent_disk_headroom"]);
		expect(lowRatio.phase).toBe("degraded");
		// Small volume: half the disk free still gates when it is under the absolute floor.
		const small = 10 * 1024 ** 3;
		const lowBytes = projectRuntimeCycle(
			sources({ agentDisk: { path, freeBytes: AGENT_DISK_MIN_FREE_BYTES - 1, totalBytes: small } }),
			generatedAt,
		);
		expect(lowBytes.gates).toEqual(["agent_disk_headroom"]);
		// Missing evidence never reads as healthy.
		const unobservable = projectRuntimeCycle(
			sources({ agentDisk: { path, freeBytes: null, totalBytes: null } }),
			generatedAt,
		);
		expect(unobservable.gates).toEqual(["agent_disk_headroom"]);
		// No broker-bound agent directory (isolated tests): nothing to observe, no gate.
		expect(projectRuntimeCycle(sources(), generatedAt).agentDisk).toBeNull();
	});

	test("an unobserved current-gateway lane disk snapshot gates; an older gateway omits the field", () => {
		const unobserved = projectRuntimeCycle(sources({ laneDisk: null }), generatedAt);
		expect(unobserved.gates).toEqual(["lane_disk_unobserved"]);
		expect(unobserved.phase).toBe("degraded");
		expect(unobserved.laneDisk).toBeNull();
		const older = projectRuntimeCycle(sources({ laneDisk: undefined }), generatedAt);
		expect(older.gates).toEqual([]);
		expect("laneDisk" in older).toBe(false);
		const healthy = projectRuntimeCycle(sources(), generatedAt);
		expect(healthy.gates).toEqual([]);
		expect(healthy.laneDisk?.lowFreeDisk).toBe(false);
		const low = projectRuntimeCycle(
			sources({
				laneDisk: {
					path: "/var/gajaeway/lanes",
					totalBytes: 1,
					reclaimableBytes: 0,
					filesystemFreeBytes: 1,
					filesystemTotalBytes: 10,
					dirtyAttemptEnded: 0,
					unprovenLandingAttemptEnded: 0,
					lowFreeDisk: true,
				},
			}),
			generatedAt,
		);
		expect(low.gates).toEqual(["lane_disk_headroom"]);
	});

	test("observeAgentDisk reads filesystem headroom without touching the directory", () => {
		const observed = observeAgentDisk(tmpdir());
		expect(observed.freeBytes).toBeGreaterThan(0);
		expect(observed.totalBytes).toBeGreaterThanOrEqual(observed.freeBytes as number);
		expect(observeAgentDisk(join(tmpdir(), "gajaeway-missing-agent-dir-15"))).toEqual({
			path: join(tmpdir(), "gajaeway-missing-agent-dir-15"),
			freeBytes: null,
			totalBytes: null,
		});
	});

	test("pending work with nothing in flight past the starvation window is a gate, not dispatching", () => {
		const busy = projectRuntimeCycle(
			sources({ inboundCounts: new Map([["pending", 159]]), oldestStarvedPendingMs: INBOUND_STARVATION_MS - 1 }),
			generatedAt,
		);
		expect(busy.phase).toBe("dispatching");
		expect(busy.gates).toEqual([]);
		const starved = projectRuntimeCycle(
			sources({ inboundCounts: new Map([["pending", 159]]), oldestStarvedPendingMs: INBOUND_STARVATION_MS }),
			generatedAt,
		);
		expect(starved.phase).toBe("degraded");
		expect(starved.gates).toEqual(["inbound_starved"]);
	});

	test("issue #189: a run of terminal monitor failures degrades the cycle even with no failed/stuck rows", () => {
		// 26 consecutive failed_no_retry slots projected idle: failed_no_retry is
		// terminal, so neither monitor_settlement_failed nor _stuck ever fired.
		const below = projectRuntimeCycle(
			sources({
				monitorStages: new Map([["failed_no_retry", 2]]),
				monitorTerminalStreak: MONITOR_TERMINAL_STREAK_THRESHOLD - 1,
			}),
			generatedAt,
		);
		expect(below.gates).toEqual([]);
		expect(below.phase).toBe("idle");
		const outage = projectRuntimeCycle(
			sources({ monitorStages: new Map([["failed_no_retry", 26]]), monitorTerminalStreak: 26 }),
			generatedAt,
		);
		expect(outage.gates).toEqual(["monitor_dispatch_failing"]);
		expect(outage.phase).toBe("degraded");
	});

	test("issue #189: broker respawn churn is a gate, not a string of healthy verdicts", () => {
		const churn = projectRuntimeCycle(sources({ brokerRespawnChurn: true }), generatedAt);
		expect(churn.gates).toEqual(["broker_respawn_churn"]);
		expect(churn.phase).toBe("degraded");
	});

	test("broker index lock exit records gate matching causes but ignore ordinary and unknown records", () => {
		const startupLock = projectRuntimeCycle(
			sources({ brokerExitRecord: { reason: "startup-lock-blocked", extra: { ignored: true } } }),
			generatedAt,
		);
		expect(startupLock.gates).toEqual(["broker_index_lock_blocked"]);
		expect(startupLock.phase).toBe("degraded");

		const retainedRemoval = projectRuntimeCycle(
			sources({ brokerExitRecord: { reason: "startup-error", detail: "retained removal transition detected" } }),
			generatedAt,
		);
		expect(retainedRemoval.gates).toEqual(["broker_index_lock_blocked"]);
		expect(retainedRemoval.phase).toBe("degraded");

		const heartbeatLock = projectRuntimeCycle(
			sources({
				brokerExitRecord: {
					reason: "heartbeat-renewal-blocked",
					blockingLockPath: "/agent/sessions/index.jsonl.lock.removing",
				},
			}),
			generatedAt,
		);
		expect(heartbeatLock.gates).toEqual(["broker_index_lock_blocked"]);

		const blockingPathOnly = projectRuntimeCycle(
			sources({ brokerExitRecord: { reason: "startup-error", blockingLockPath: "/agent/x.lock.removing" } }),
			generatedAt,
		);
		expect(blockingPathOnly.gates).toEqual(["broker_index_lock_blocked"]);

		const retainedRemovalReason = projectRuntimeCycle(
			sources({ brokerExitRecord: { reason: "RETAINED REMOVAL TRANSITION refused" } }),
			generatedAt,
		);
		expect(retainedRemovalReason.gates).toEqual(["broker_index_lock_blocked"]);

		const ordinary = projectRuntimeCycle(
			sources({ brokerExitRecord: { reason: "normal-exit", detail: "clean shutdown" } }),
			generatedAt,
		);
		expect(ordinary.gates).toEqual([]);

		for (const brokerExitRecord of [
			undefined,
			null,
			"unknown record",
			[],
			{ reason: { toString: "startup-lock-blocked" }, detail: { includes: "retained removal transition" } },
		]) {
			const unknown = projectRuntimeCycle(sources({ brokerExitRecord }), generatedAt);
			expect(unknown.gates).not.toContain("broker_index_lock_blocked");
		}
	});

	test("runtime-cycle snapshot reads the broker exit file from agentDir without changing GJC state", async () => {
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-cycle-broker-exit-"));
		const database = await Store.open(join(directory, "gateway.db"));
		try {
			const agentDir = join(directory, "agent");
			const sdkDir = join(agentDir, "sdk");
			const exitPath = join(sdkDir, "broker.exit.json");
			await mkdir(sdkDir, { recursive: true });
			const matchingRecord = '{"reason":"startup-lock-blocked","detail":"retained removal transition"}';
			await writeFile(exitPath, matchingRecord);

			const projector = new RuntimeCycleProjector(database, { queueDepth: 0 }, { agentDir });
			const blocked = projector.project();
			expect(blocked.gates).toContain("broker_index_lock_blocked");
			expect(blocked.phase).toBe("degraded");
			expect(await readFile(exitPath, "utf8")).toBe(matchingRecord);

			const malformedFields = '{"reason":{"toString":null},"detail":{"includes":"retained removal transition"}}';
			await writeFile(exitPath, malformedFields);
			expect(projector.project().gates).not.toContain("broker_index_lock_blocked");

			await writeFile(exitPath, '{"reason":"ordinary-shutdown"}');
			expect(projector.project().gates).not.toContain("broker_index_lock_blocked");

			// Invalid/missing primary records fall through to the startup record.
			const startupPath = join(sdkDir, "broker.startup-exit.json");
			await writeFile(startupPath, '{"reason":"STARTUP-LOCK-BLOCKED","unknown":true}');
			for (const invalid of ["invalid JSON", "null", "[]"]) {
				await writeFile(exitPath, invalid);
				expect(projector.project().gates).toContain("broker_index_lock_blocked");
			}
			await rm(exitPath);
			expect(projector.project().gates).toContain("broker_index_lock_blocked");
			await rm(startupPath);
			expect(projector.project().gates).not.toContain("broker_index_lock_blocked");
		} finally {
			database.close();
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("empty durable state projects idle with no gates", () => {
		const result = projectRuntimeCycle(sources(), generatedAt);
		expect(result.phase).toBe("idle");
		expect(result.gates).toEqual([]);
		expect(result.sessions).toEqual([]);
		expect(result.generatedAt).toBe(generatedAt);
		expect(result.instanceId).toBe("test-instance");
	});

	test("a saturated lane cap gates lane_capacity_exhausted and reports the census", () => {
		const result = projectRuntimeCycle(sources({ activeLanes: 8, maxLanes: 8 }), generatedAt);
		expect(result.gates).toContain("lane_capacity_exhausted");
		expect(result.phase).toBe("degraded");
		expect(result.lanes).toEqual({ active: 8, max: 8 });
		const below = projectRuntimeCycle(sources({ activeLanes: 7, maxLanes: 8 }), generatedAt);
		expect(below.gates).toEqual([]);
		expect(below.lanes).toEqual({ active: 7, max: 8 });
	});

	test("an unbound worker lane is retired only on positive settled-job evidence", () => {
		const unbound = {
			...boundSession,
			origin_key: "work/task/repo-fix",
			origin_ref_json: JSON.stringify({ platform: "work", kind: "task", conversationId: "repo-fix" }),
			gjc_session_id: "",
			epoch: 2,
		};
		// Retired: the lane job settled (done/aborted/attempt_ended) and the binding was cleared.
		const retired = projectRuntimeCycle(
			sources({ sessionRows: [unbound], settledWorkOrigins: new Set(["work/task/repo-fix"]) }),
			generatedAt,
		);
		expect(retired.gates).toEqual([]);
		expect(retired.phase).toBe("idle");
		// No lane job at all: a failed first bind (rebindEpoch runs before the job
		// row exists). Same row shape, but nothing vouches for it: stays gated.
		const failedBind = projectRuntimeCycle(sources({ sessionRows: [unbound] }), generatedAt);
		expect(failedBind.gates).toContain("stale_session_identity");
		expect(failedBind.phase).toBe("degraded");
	});

	test("an origin unbound by a broker cutover and untouched since is history, not a stuck rebind", () => {
		const cutoverAt = "2026-08-10T00:00:00.000Z";
		// Quarantined worker lane: its job is excluded from settled evidence, yet the cutover unbound it.
		const quarantinedLane = {
			...boundSession,
			origin_key: "work/task/old-fix",
			origin_ref_json: JSON.stringify({ platform: "work", kind: "task", conversationId: "old-fix" }),
			gjc_session_id: "",
			last_activity_at: "2026-08-09T00:00:00.000Z",
		};
		// Legacy persona origin no longer addressed after the cutover.
		const legacyOrigin = {
			...boundSession,
			origin_key: "monitor/eventtype/memory.audit",
			gjc_session_id: "",
			last_activity_at: cutoverAt,
		};
		const history = projectRuntimeCycle(
			sources({ sessionRows: [quarantinedLane, legacyOrigin], latestCutoverAt: cutoverAt }),
			generatedAt,
		);
		expect(history.gates).toEqual([]);
		expect(history.phase).toBe("idle");
		expect(history.sessions.map((s) => s.sessionId)).toEqual(["", ""]);

		// Work admitted for the origin since the cutover (its first bind may have
		// failed without touching the row): gated even with a pre-cutover timestamp.
		const addressed = projectRuntimeCycle(
			sources({
				sessionRows: [quarantinedLane, legacyOrigin],
				latestCutoverAt: cutoverAt,
				addressedSinceCutover: new Set([legacyOrigin.origin_key]),
			}),
			generatedAt,
		);
		expect(addressed.gates).toContain("stale_session_identity");

		// An epoch bump (/new, work.run) after the cutover stamps last_activity_at: still gated.
		const rebinding = { ...legacyOrigin, last_activity_at: "2026-08-10T00:00:00.001Z" };
		const stuck = projectRuntimeCycle(sources({ sessionRows: [rebinding], latestCutoverAt: cutoverAt }), generatedAt);
		expect(stuck.gates).toContain("stale_session_identity");

		// Without any cutover the same unbound rows stay gated.
		const noCutover = projectRuntimeCycle(sources({ sessionRows: [quarantinedLane, legacyOrigin] }), generatedAt);
		expect(noCutover.gates).toContain("stale_session_identity");

		// A negative epoch is never excused by age.
		const negative = projectRuntimeCycle(
			sources({ sessionRows: [{ ...legacyOrigin, epoch: -1 }], latestCutoverAt: cutoverAt }),
			generatedAt,
		);
		expect(negative.gates).toContain("stale_session_identity");
	});

	test("healthy bound session with no work projects idle and carries identity/provenance", () => {
		const result = projectRuntimeCycle(sources({ sessionRows: [boundSession] }), generatedAt);
		expect(result.phase).toBe("idle");
		expect(result.gates).toEqual([]);
		expect(result.sessions).toHaveLength(1);
		expect(result.sessions[0]).toMatchObject({
			originKey: "discord/dm/c1/peer=p1",
			epoch: 3,
			sessionId: "sess-1234567890abcdef",
			pendingInbound: 0,
			unsettledDeliveries: 0,
			oldestUnsettledAgeMs: null,
		});
		expect(result.sessions[0].origin).toMatchObject({ platform: "discord", kind: "dm" });
	});

	test("mid-rebind session (empty gjc session id) gates as stale identity, never healthy", () => {
		const result = projectRuntimeCycle(
			sources({ sessionRows: [{ ...boundSession, gjc_session_id: "", epoch: 4 }] }),
			generatedAt,
		);
		// Fail-closed: epoch is visible but identity is unbound; the operator must see it.
		expect(result.gates).toContain("stale_session_identity");
		expect(result.phase).toBe("degraded");
		expect(result.sessions[0].sessionId).toBe("");
		expect(result.sessions[0].epoch).toBe(4);
	});

	test("claimed inbound message projects dispatching", () => {
		const result = projectRuntimeCycle(sources({ inFlightInbound: 1 }), generatedAt);
		expect(result.phase).toBe("dispatching");
		expect(result.gates).toEqual([]);
	});

	test("pending (unclaimed) inbound also projects dispatching", () => {
		const result = projectRuntimeCycle(sources({ inboundCounts: new Map([["pending", 2]]) }), generatedAt);
		expect(result.phase).toBe("dispatching");
		expect(result.inFlightInbound).toBe(0);
	});

	test("unsettled delivery projects delivering; settled alone does not", () => {
		const delivering = projectRuntimeCycle(
			sources({ unsettledByOrigin: new Map([["k", { n: 1, oldestMs: 5_000 }]]) }),
			generatedAt,
		);
		expect(delivering.phase).toBe("delivering");
		const settled = projectRuntimeCycle(
			sources({
				deliveryCounts: new Map([
					["confirmed", 7],
					["expired", 2],
				]),
			}),
			generatedAt,
		);
		expect(settled.phase).toBe("idle");
		expect(settled.deliveries).toEqual({
			pending: 0,
			inflight: 0,
			confirmed: 7,
			failedAmbiguous: 0,
			expired: 2,
		});
	});

	test("pending inbound for an origin with no session row still counts in the census", () => {
		// First-message case: inboundEnqueue is durable before ensureSession ever runs,
		// so a session-summing census would read pending=0 while the phase says dispatching.
		const result = projectRuntimeCycle(sources({ inboundCounts: new Map([["pending", 3]]) }), generatedAt);
		expect(result.phase).toBe("dispatching");
		expect(result.pendingInbound).toBe(3);
		expect(result.inFlightInbound).toBe(0);
	});

	test("in-flight memory closure projects draining", () => {
		const result = projectRuntimeCycle(sources({ memoryClosing: true }), generatedAt);
		expect(result.phase).toBe("draining");
		expect(result.memoryClosing).toBe(true);
	});

	test("durable unsettled memory intents also project draining across a restart", () => {
		// queueDepth is in-memory and lost on restart; the durable census is not.
		const result = projectRuntimeCycle(
			sources({
				memoryIntents: new Map([
					["written", 1],
					["committed", 2],
				]),
			}),
			generatedAt,
		);
		expect(result.phase).toBe("draining");
		expect(result.memoryClosing).toBe(true);
		expect(result.memoryIntents).toMatchObject({ written: 1, committed: 2 });
	});

	test("quarantined memory intent gates memory_closure_blocked and degrades", () => {
		const result = projectRuntimeCycle(sources({ memoryIntents: new Map([["quarantined", 1]]) }), generatedAt);
		expect(result.gates).toContain("memory_closure_blocked");
		expect(result.phase).toBe("degraded");
	});
	test("memory git index lock gates the projection and preserves its observation", () => {
		const lock = { path: "/memory/.git/index.lock", ageMs: 60_000 };
		const result = projectRuntimeCycle(sources({ memoryGitIndexLock: lock }), generatedAt);
		expect(result.gates).toContain("memory_git_index_locked");
		expect(result.memoryGitIndexLock).toEqual(lock);
		expect(result.phase).toBe("degraded");
	});

	test("failed monitor event gates monitor_settlement_failed and degrades", () => {
		const result = projectRuntimeCycle(
			sources({
				monitorStages: new Map([
					["failed", 1],
					["delivered", 5],
				]),
			}),
			generatedAt,
		);
		expect(result.gates).toContain("monitor_settlement_failed");
		expect(result.phase).toBe("degraded");
		expect(result.monitorEvents).toEqual([
			{ stage: "delivered", count: 5 },
			{ stage: "failed", count: 1 },
		]);
	});

	test("failed_ambiguous deliveries are unsettled work but not a gate by themselves", () => {
		const result = projectRuntimeCycle(
			sources({
				deliveryCounts: new Map([["failed_ambiguous", 1]]),
				unsettledByOrigin: new Map([["k", { n: 1, oldestMs: 60_000 }]]),
			}),
			generatedAt,
		);
		// Ambiguity is honest at-least-once semantics, not unknown settlement.
		expect(result.gates).toEqual([]);
		expect(result.phase).toBe("delivering");
		expect(result.deliveries.failedAmbiguous).toBe(1);
	});

	test("unknown delivery state gates delivery_settlement_unknown — never silently healthy", () => {
		const result = projectRuntimeCycle(
			sources({
				deliveryCounts: new Map([
					["pending", 1],
					["bound", 1],
				]),
				unknownDeliveryStates: ["bound"],
			}),
			generatedAt,
		);
		expect(result.gates).toContain("delivery_settlement_unknown");
		expect(result.phase).toBe("degraded");
	});

	test("unknown inbound queue state also gates delivery_settlement_unknown", () => {
		const result = projectRuntimeCycle(sources({ unknownInboundStates: ["poof"] }), generatedAt);
		expect(result.gates).toContain("delivery_settlement_unknown");
		expect(result.phase).toBe("degraded");
	});

	test("degraded dominates concurrent busy work — never reported as merely dispatching", () => {
		const result = projectRuntimeCycle(
			sources({
				inFlightInbound: 2,
				unsettledByOrigin: new Map([["k", { n: 3, oldestMs: 1_000 }]]),
				memoryIntents: new Map([["quarantined", 1]]),
			}),
			generatedAt,
		);
		expect(result.phase).toBe("degraded");
		expect(result.gates).toEqual(["memory_closure_blocked"]);
	});

	test("per-origin pending inbound and unsettled delivery ages attach to the right session", () => {
		const result = projectRuntimeCycle(
			sources({
				sessionRows: [boundSession],
				inboundPendingByOrigin: new Map([["discord/dm/c1/peer=p1", 2]]),
				unsettledByOrigin: new Map([["discord/dm/c1/peer=p1", { n: 1, oldestMs: 42_000 }]]),
			}),
			generatedAt,
		);
		expect(result.sessions[0].pendingInbound).toBe(2);
		expect(result.sessions[0].unsettledDeliveries).toBe(1);
		expect(result.sessions[0].oldestUnsettledAgeMs).toBe(42_000);
	});

	test("aggregate and per-origin context drift project without exposing message bodies", () => {
		const context = {
			unread: 4,
			expired: 287,
			truncated: 12,
			omittedOldestAt: "2026-08-27T00:00:00.000Z",
			omittedNewestAt: "2026-08-28T01:00:00.000Z",
			floorAt: "2026-08-28T02:00:00.000Z",
		};
		const result = projectRuntimeCycle(
			sources({
				sessionRows: [boundSession],
				contextByOrigin: new Map([[boundSession.origin_key, context]]),
				contextDiff: { ...context, floorAt: null },
			}),
			generatedAt,
		);
		expect(result.contextDiff).toEqual({ ...context, floorAt: null });
		expect(result.sessions[0]?.contextDiff).toEqual(context);
		expect(JSON.stringify(result)).not.toContain("private body");
	});

	test("an unparseable stored origin ref still surfaces the session instead of hiding it", () => {
		const result = projectRuntimeCycle(
			sources({ sessionRows: [{ ...boundSession, origin_ref_json: "{not json" }] }),
			generatedAt,
		);
		expect(result.sessions).toHaveLength(1);
		expect(result.sessions[0].originKey).toBe(boundSession.origin_key);
	});

	test("runtime-cycle diagnostics include only the five newest monitor failures", async () => {
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-cycle-monitor-failures-"));
		const database = await Store.open(join(directory, "gateway.db"));
		try {
			for (let index = 0; index < 6; index++) {
				const eventId = `failure-${index}`;
				database.transaction((tx) => {
					database.monitors.eventCreate(tx, {
						eventId,
						monitorId: "monitor-1",
						eventType: "memory.audit",
						payloadJson: "{}",
						firedAt: new Date(index).toISOString(),
					});
					database.monitors.eventUpdate(tx, eventId, "failed");
					database.monitors.failureRecord(
						tx,
						eventId,
						"internal_error",
						index === 5
							? "delivery failed: https://api.example/private-token; inspect /opt/app/credentials with spaces.json"
							: '{"causeCode":"sdk_prompt_terminal_failed","message":"The model is temporarily unavailable"}',
					);
				});
			}
			const result = new RuntimeCycleProjector(database, { queueDepth: 0 }).project();
			expect(result.monitorFailures.map((failure) => failure.eventId)).toEqual([
				"failure-5",
				"failure-4",
				"failure-3",
				"failure-2",
				"failure-1",
			]);
			expect(result.monitorFailures[0]).toMatchObject({
				code: "internal_error",
				detail: "delivery failed: [url] inspect [path]",
				stage: "failed",
			});
			expect(result.monitorFailures[0]?.detail).not.toContain("api.example");
			expect(result.monitorFailures[0]?.detail).not.toContain("/opt/app");
		} finally {
			database.close();
			await rm(directory, { recursive: true, force: true });
		}
	});
	test("gateObservations report sampled age from injected gateSince and ignore corrupt values", () => {
		const result = projectRuntimeCycle(
			sources({
				memoryIntents: new Map([["quarantined", 1]]),
				gateSince: new Map([["memory_closure_blocked", "2026-08-25T23:59:30.000Z"]]),
			}),
			generatedAt,
		);
		expect(result.gates).toEqual(["memory_closure_blocked"]);
		expect(result.gateObservations).toEqual([
			{
				gate: "memory_closure_blocked",
				observedSince: "2026-08-25T23:59:30.000Z",
				sampledAgeMs: 30_000,
				basis: "sampled",
			},
		]);
		const corrupt = projectRuntimeCycle(
			sources({
				memoryIntents: new Map([["quarantined", 1]]),
				gateSince: new Map([["memory_closure_blocked", "not-a-timestamp"]]),
			}),
			generatedAt,
		);
		expect(corrupt.gateObservations).toEqual([
			{ gate: "memory_closure_blocked", observedSince: generatedAt, sampledAgeMs: 0, basis: "sampled" },
		]);
	});

	test("gateObservations persist first-seen sample and accumulate across projector restarts", async () => {
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-cycle-gate-duration-"));
		const database = await Store.open(join(directory, "gateway.db"));
		try {
			const t0 = new Date("2026-12-19T10:00:00.000Z");
			const first = new RuntimeCycleProjector(database, { queueDepth: 0 }, { brokerRespawnChurn: () => true });
			const initial = first.project(t0);
			expect(initial.phase).toBe("degraded");
			expect(initial.gates).toEqual(["broker_respawn_churn"]);
			expect(initial.gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t0.toISOString(), sampledAgeMs: 0, basis: "sampled" },
			]);
			expect(
				JSON.parse(database.core.metaGet(`${CYCLE_GATE_SINCE_META_PREFIX}broker_respawn_churn`) ?? "null"),
			).toEqual({
				since: t0.toISOString(),
				observedAt: t0.toISOString(),
			});

			const t1 = new Date(t0.getTime() + 90_000);
			expect(first.project(t1).gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t0.toISOString(), sampledAgeMs: 90_000, basis: "sampled" },
			]);

			// A restarted gateway carries the sampled run across a short observation gap.
			const restarted = new RuntimeCycleProjector(database, { queueDepth: 0 }, { brokerRespawnChurn: () => true });
			const t2 = new Date(t1.getTime() + 90_000);
			const afterRestart = restarted.project(t2);
			expect(afterRestart.phase).toBe("degraded");
			expect(afterRestart.gates).toEqual(["broker_respawn_churn"]);
			expect(afterRestart.gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t0.toISOString(), sampledAgeMs: 180_000, basis: "sampled" },
			]);
		} finally {
			database.close();
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("gateObservations track observed clear and reactivation without an intervening ops.cycle request", async () => {
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-cycle-gate-observer-"));
		const database = await Store.open(join(directory, "gateway.db"));
		try {
			let churn = true;
			const projector = new RuntimeCycleProjector(database, { queueDepth: 0 }, { brokerRespawnChurn: () => churn });
			const t0 = new Date("2026-12-19T10:00:00.000Z");
			expect(projector.project(t0).gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t0.toISOString(), sampledAgeMs: 0, basis: "sampled" },
			]);
			const key = `${CYCLE_GATE_SINCE_META_PREFIX}broker_respawn_churn`;

			// The independent observer sees the clear without any ops.cycle request.
			churn = false;
			const t1 = new Date(t0.getTime() + 60_000);
			expect(projector.observeGateEpisodes(t1)).toBeUndefined();
			expect(database.core.metaGet(key)).toBeUndefined();

			// Reactivation is recorded as a fresh sampled run before the next request.
			churn = true;
			const t2 = new Date(t0.getTime() + 120_000);
			expect(projector.observeGateEpisodes(t2)).toBeUndefined();
			const t3 = new Date(t0.getTime() + 150_000);
			expect(projector.project(t3).gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t2.toISOString(), sampledAgeMs: 30_000, basis: "sampled" },
			]);
		} finally {
			database.close();
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("gateObservations keep sampled-age semantics across an unobserved clear and reactivation", async () => {
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-cycle-gate-unobserved-"));
		const database = await Store.open(join(directory, "gateway.db"));
		try {
			let churn = true;
			const projector = new RuntimeCycleProjector(database, { queueDepth: 0 }, { brokerRespawnChurn: () => churn });
			const t0 = new Date("2026-12-19T10:00:00.000Z");
			expect(projector.project(t0).gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t0.toISOString(), sampledAgeMs: 0, basis: "sampled" },
			]);

			// The gate clears and reactivates between samples (e.g. old events expire
			// and new churn arrives before the next 60s reconcile tick). The projector
			// cannot observe that transition, so it must not present the reused
			// timestamp as continuous degraded time.
			churn = false;
			churn = true;
			const t1 = new Date(t0.getTime() + 30_000);
			const observed = projector.project(t1).gateObservations;
			expect(observed).toEqual([
				{
					gate: "broker_respawn_churn",
					observedSince: t0.toISOString(),
					sampledAgeMs: 30_000,
					basis: "sampled",
				},
			]);
			expect(observed?.[0]).not.toHaveProperty("durationMs");
			expect(observed?.[0]).not.toHaveProperty("since");
		} finally {
			database.close();
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("gateObservations restart a sampled run when the observation gap leaves continuity unproven", async () => {
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-cycle-gate-gap-"));
		const database = await Store.open(join(directory, "gateway.db"));
		try {
			const projector = new RuntimeCycleProjector(database, { queueDepth: 0 }, { brokerRespawnChurn: () => true });
			const t0 = new Date("2026-12-19T10:00:00.000Z");
			expect(projector.project(t0).gateObservations?.[0]?.observedSince).toBe(t0.toISOString());
			const t1 = new Date(t0.getTime() + 10 * 60_000);
			expect(projector.project(t1).gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t1.toISOString(), sampledAgeMs: 0, basis: "sampled" },
			]);
		} finally {
			database.close();
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("gateObservation persistence failure does not abort the computed cycle result", async () => {
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-cycle-gate-write-failure-"));
		const database = await Store.open(join(directory, "gateway.db"));
		const originalMetaSet = database.core.metaSet;
		try {
			const projector = new RuntimeCycleProjector(database, { queueDepth: 0 }, { brokerRespawnChurn: () => true });
			database.core.metaSet = () => {
				throw new Error("SQLITE_FULL: database or disk is full at /var/lib/gateway/gateway.db");
			};
			const t0 = new Date("2026-12-19T10:00:00.000Z");
			const result = projector.project(t0);
			expect(result.phase).toBe("degraded");
			expect(result.gates).toEqual(["broker_respawn_churn"]);
			expect(result.gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t0.toISOString(), sampledAgeMs: 0, basis: "sampled" },
			]);
			expect(result.gateObservationPersistenceError).toContain("SQLITE_FULL");
			expect(result.gateObservationPersistenceError).not.toContain("/var/lib/gateway");
		} finally {
			database.core.metaSet = originalMetaSet;
			database.close();
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("gateObservations clear stored entries when a sample finds the gate clear and reset on re-degrade", async () => {
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-cycle-gate-clear-"));
		const database = await Store.open(join(directory, "gateway.db"));
		try {
			let churn = true;
			const projector = new RuntimeCycleProjector(database, { queueDepth: 0 }, { brokerRespawnChurn: () => churn });
			const t0 = new Date("2026-12-19T10:00:00.000Z");
			expect(projector.project(t0).gates).toEqual(["broker_respawn_churn"]);
			const t1 = new Date(t0.getTime() + 60_000);
			expect(projector.project(t1).gateObservations?.[0]?.sampledAgeMs).toBe(60_000);

			churn = false;
			const cleared = projector.project(new Date(t0.getTime() + 120_000));
			expect(cleared.phase).toBe("idle");
			expect(cleared.gates).toEqual([]);
			expect(cleared.gateObservations).toEqual([]);
			expect(database.core.metaGet(`${CYCLE_GATE_SINCE_META_PREFIX}broker_respawn_churn`)).toBeUndefined();
			expect(
				database.core.metaKeysInRange(CYCLE_GATE_SINCE_META_PREFIX, `${CYCLE_GATE_SINCE_META_PREFIX}\uffff`),
			).toEqual([]);

			churn = true;
			const t2 = new Date(t0.getTime() + 180_000);
			expect(projector.project(t2).gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t2.toISOString(), sampledAgeMs: 0, basis: "sampled" },
			]);
		} finally {
			database.close();
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("gateObservations reset corrupt or future stored timestamps and prune orphan entries", async () => {
		const directory = await mkdtemp(join(tmpdir(), "gajaeway-cycle-gate-corrupt-"));
		const database = await Store.open(join(directory, "gateway.db"));
		try {
			const projector = new RuntimeCycleProjector(database, { queueDepth: 0 }, { brokerRespawnChurn: () => true });
			const t0 = new Date("2026-12-19T10:00:00.000Z");
			const key = `${CYCLE_GATE_SINCE_META_PREFIX}broker_respawn_churn`;
			database.core.metaSet(key, "not-a-timestamp");
			database.core.metaSet(`${CYCLE_GATE_SINCE_META_PREFIX}origin_silent`, "2020-01-01T00:00:00.000Z");
			database.core.metaSet(`${CYCLE_GATE_SINCE_META_PREFIX}unrecognized_gate`, "garbage");

			const corrupt = projector.project(t0);
			expect(corrupt.gates).toEqual(["broker_respawn_churn"]);
			expect(corrupt.gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t0.toISOString(), sampledAgeMs: 0, basis: "sampled" },
			]);
			expect(JSON.parse(database.core.metaGet(key) ?? "null")).toEqual({
				since: t0.toISOString(),
				observedAt: t0.toISOString(),
			});
			expect(database.core.metaGet(`${CYCLE_GATE_SINCE_META_PREFIX}origin_silent`)).toBeUndefined();
			expect(database.core.metaGet(`${CYCLE_GATE_SINCE_META_PREFIX}unrecognized_gate`)).toBeUndefined();

			const t1 = new Date(t0.getTime() + 60_000);
			const futureIso = new Date(t0.getTime() + 3_600_000).toISOString();
			database.core.metaSet(key, JSON.stringify({ since: futureIso, observedAt: futureIso }));
			const future = projector.project(t1);
			expect(future.gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t1.toISOString(), sampledAgeMs: 0, basis: "sampled" },
			]);
			expect(JSON.parse(database.core.metaGet(key) ?? "null")).toEqual({
				since: t1.toISOString(),
				observedAt: t1.toISOString(),
			});

			database.core.metaDelete(key);
			const t2 = new Date(t0.getTime() + 120_000);
			expect(projector.project(t2).gateObservations).toEqual([
				{ gate: "broker_respawn_churn", observedSince: t2.toISOString(), sampledAgeMs: 0, basis: "sampled" },
			]);
		} finally {
			database.close();
			await rm(directory, { recursive: true, force: true });
		}
	});
});
