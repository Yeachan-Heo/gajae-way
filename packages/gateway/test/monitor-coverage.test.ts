import { afterEach, expect, spyOn, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry, validateSpec } from "../src/monitors/registry";
import { submitCheckpoint } from "../src/monitors/runtime";
import { startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { coverageEnabledKey, coveragePage } from "../src/store/monitor-coverage";
import { sessionPortFromScript } from "./session-port.fake";

const homes: string[] = [];
const stores: Store[] = [];
afterEach(async () => {
	for (const store of stores.splice(0)) store.close();
	for (const home of homes.splice(0)) await rm(home, { recursive: true, force: true });
});
const at = (hour: number) => `2026-12-01T${String(hour).padStart(2, "0")}:00:00.000Z`;
test("continuous coverage rejects producers without explicit interval contracts", () => {
	for (const trigger of [
		{ kind: "cron" as const, schedule: "* * * * *" },
		{ kind: "script" as const, command: ["poll"], intervalMs: 1000 },
		{ kind: "watcher" as const, root: "/tmp" },
	]) {
		expect(() =>
			validateSpec({ name: "unsupported", eventTypes: ["poll"], trigger, continuousCoverage: true }),
		).toThrow("requires a webhook");
	}
});
async function fixture(continuousCoverage = true, enabled = true) {
	const home = await mkdtemp(join(tmpdir(), "coverage-"));
	homes.push(home);
	const path = join(home, "gateway.db");
	const store = await Store.open(path);
	stores.push(store);
	const monitor = new MonitorRegistry(store).add({
		name: "coverage",
		trigger: { kind: "webhook", route: "coverage" },
		eventTypes: ["poll"],
		continuousCoverage,
		enabled,
	});
	const event = (
		id: string,
		from: number,
		to: number,
		stage: "failed" | "failed_no_retry" | "authored_no_delivery",
		note = "Checked the interval; no changes.",
	) => {
		store.transaction((tx) => {
			store.monitors.eventCreate(tx, {
				eventId: id,
				monitorId: monitor.monitorId,
				eventType: "poll",
				payloadJson: JSON.stringify({ coverage: { from: at(from), to: at(to) } }),
				firedAt: at(to),
			});
			if (stage === "authored_no_delivery") store.monitors.authoredOutputCreate(tx, id, note);
			store.monitors.eventUpdate(tx, id, stage);
		});
	};
	const reconcile = () => store.transaction((tx) => store.monitors.reconcileCoverage(tx, monitor.monitorId));
	const gaps = () => store.monitors.coverage(monitor.monitorId).gaps;
	return { store, path, monitor, event, reconcile, gaps };
}

test("native checkpoint validation rejects ambiguous sources and untrusted bounds", () => {
	const checkpoint = { source: "batch", from: at(1), to: at(2) };
	const validate = (coverageCheckpoints: (typeof checkpoint)[], continuousCoverage = true) =>
		validateSpec({
			name: "poll",
			eventTypes: ["poll"],
			continuousCoverage,
			trigger: { kind: "script", command: ["poll"], intervalMs: 60000, coverageCheckpoints },
		});
	expect(() => validate([checkpoint, checkpoint])).toThrow("unique");
	expect(() => validate([{ ...checkpoint, source: " batch " }])).toThrow("trimmed");
	expect(() => validate([{ ...checkpoint, to: at(1) }])).toThrow("increasing");
	expect(() => validate([checkpoint], false)).toThrow("continuousCoverage");
});

for (const trigger of [
	{ kind: "cron" as const, schedule: "0 * * * *" },
	{ kind: "script" as const, command: ["poll"], intervalMs: 60000 },
	{ kind: "watcher" as const, root: "/tmp" },
]) {
	test(`${trigger.kind}: persisted checkpoints survive restart, deduplicate and backfill only explicit ranges`, async () => {
		const f = await fixture();
		const source = (n: number) => (trigger.kind === "cron" ? at(n) : `/tmp/batch-${n}`);
		const coverageCheckpoints = [
			[1, 5],
			[7, 8],
			[2, 4],
			[1, 5],
		].map(([from, to], i) => ({ source: source(i + 10), from: at(Number(from)), to: at(Number(to)) }));
		const monitor = new MonitorRegistry(f.store).add({
			name: "native",
			eventTypes: ["poll"],
			continuousCoverage: true,
			burstPolicy: "coalesce",
			trigger: { ...trigger, coverageCheckpoints },
		});
		const id = monitor.monitorId;
		f.store.transaction((tx) => f.store.monitors.setCreatedAt(tx, id, at(0)));
		let admissions = 0;
		const fire = (database: Store, n: number) => {
			const registry = new MonitorRegistry(database);
			const propagator = new MonitorPropagator({
				database,
				registry,
				sessionPort: sessionPortFromScript({
					respond: async () => {
						throw new Error("unexpected dispatch");
					},
				}),
				memory: {} as never,
				delivery: new DeliveryService(database),
				emit: (event) => {
					if (event.stage === "admitted") admissions++;
				},
			});
			try {
				return submitCheckpoint(registry, propagator, monitor, source(n));
			} finally {
				propagator.dispose();
			}
		};
		const settle = (database: Store, n: number, failed = false) => {
			const eventId = fire(database, n);
			if (!eventId) throw new Error("missing admission");
			database.transaction((tx) => {
				if (!failed) database.monitors.authoredOutputCreate(tx, eventId, "Verified bounded read.");
				database.monitors.eventUpdate(tx, eventId, failed ? "failed_no_retry" : "authored_no_delivery");
				database.monitors.reconcileCoverage(tx, id);
			});
		};
		settle(f.store, 10, true);
		f.store.close();
		stores.splice(stores.indexOf(f.store), 1);
		const db = await Store.open(f.path);
		stores.push(db);
		fire(db, 10);
		expect(fire(db, 18)).toBeNull();
		expect(admissions).toBe(1);
		const remaining = () => db.monitors.coverage(id).gaps[0]?.remaining;
		settle(db, 11);
		expect(remaining()).toEqual([{ from: at(1), to: at(5) }]);
		settle(db, 12);
		expect(remaining()).toEqual([
			{ from: at(1), to: at(2) },
			{ from: at(4), to: at(5) },
		]);
		settle(db, 13);
		fire(db, 13);
		expect(remaining()).toEqual([]);
		expect(admissions).toBe(4);
		expect(db.monitors.eventRows(id)).toHaveLength(4);
	});
}

async function pendingFixture() {
	const f = await fixture();
	const id = f.monitor.monitorId;
	const admit = (hour: number, eventType = "poll") =>
		f.store.transaction((tx) =>
			f.store.monitors.eventCreate(tx, {
				monitorId: id,
				eventId: String(hour),
				eventType,
				overlap: "skip",
				payloadJson: JSON.stringify({ coverage: { from: at(hour), to: at(hour + 1) } }),
				firedAt: at(hour + 1),
			}),
		);
	admit(1);
	return { ...f, id, admit };
}

test("cutover converts unreplayable pending coverage to a resolvable gap without touching history", async () => {
	const f = await pendingFixture();
	f.store.transaction((tx) =>
		f.store.bindings.cutoverBrokerAuthority(tx, {
			expectedAuthority: null,
			targetAuthority: { canonicalAgentDir: "/tmp/coverage-global", identity: "shared-broker" },
			evidence: "operator authorized monitor quarantine",
			disposition: "quarantine",
		}),
	);
	f.reconcile();
	f.reconcile();
	expect(f.store.monitors.coverage(f.id).pending).toEqual([]);
	expect(f.gaps()).toHaveLength(1);
	expect(f.gaps()[0]).toMatchObject({ reason: "quarantined", remaining: [{ from: at(1), to: at(2) }] });
	const registry = new MonitorRegistry(f.store);
	expect(() => registry.remove(f.id)).toThrow("coverage");
	f.store.transaction((tx) =>
		f.store.monitors.resolveCoverage(tx, f.id, { claimId: "manual", from: at(1), to: at(2), evidence: "verified" }),
	);
	expect(registry.remove(f.id)).toBe(true);
	expect(f.store.monitors.eventGet("1")).toBeUndefined();
	expect(f.store.monitors.eventGet("1", true)?.stage).toBe("admitted");
});

test("history sweep preserves partial evidence and one-shot escalation for exhausted gaps", async () => {
	const f = await fixture();
	const id = f.monitor.monitorId;
	f.event("failed", 1, 3, "failed_no_retry");
	f.event("covered", 1, 2, "authored_no_delivery");
	f.store.transaction((tx) => f.store.monitors.sweep(tx, { historyCutoff: "9999-01-01T00:00:00.000Z", batch: 10 }));
	expect(f.store.monitors.eventGet("failed")).toBeUndefined();
	f.reconcile();
	expect(f.gaps()).toHaveLength(1);
	expect(f.gaps()[0]?.remaining).toEqual([{ from: at(2), to: at(3) }]);
	const claim = () => f.store.transaction((tx) => f.store.monitors.claimCoverageEscalation(tx, id, "failed"));
	expect(claim()).toBe(true);
	expect(claim()).toBe(false);
});

test("socket evidence covers pending events that later fail without duplicate escalation", async () => {
	const f = await pendingFixture();
	f.event("original", 1, 2, "failed_no_retry");
	const resolve = () =>
		f.store.transaction((tx) =>
			f.store.monitors.resolveCoverage(tx, f.id, {
				claimId: "manual",
				from: at(1),
				to: at(2),
				evidence: "verified",
			}),
		);
	resolve();
	f.store.transaction((tx) => f.store.monitors.eventUpdate(tx, "1", "failed_no_retry"));
	resolve();
	expect(f.gaps()).toHaveLength(2);
	for (const gap of f.gaps()) {
		expect(gap.remaining).toEqual([]);
		expect(gap.claims.map((claim) => claim.claimId)).toEqual(["socket:manual"]);
	}
	expect(f.store.transaction((tx) => f.store.monitors.claimCoverageEscalation(tx, f.id, "1"))).toBe(false);
});

test("prior successful evidence covers matching later failures", async () => {
	const f = await fixture();
	f.event("first", 2, 4, "authored_no_delivery");
	f.reconcile();
	f.event("later", 1, 5, "failed_no_retry");
	f.reconcile();
	expect(f.gaps()[0]?.remaining).toEqual([
		{ from: at(1), to: at(2) },
		{ from: at(4), to: at(5) },
	]);
	f.store.transaction((tx) => {
		f.store.monitors.eventCreate(tx, {
			monitorId: f.monitor.monitorId,
			eventId: "other",
			eventType: "other",
			payloadJson: JSON.stringify({ coverage: { from: at(2), to: at(4) } }),
			firedAt: at(4),
		});
		f.store.monitors.eventUpdate(tx, "other", "failed");
	});
	expect(f.gaps()[1]?.remaining).toEqual([{ from: at(2), to: at(4) }]);
});

test("removal requires discharge of pending and failed intervals", async () => {
	const f = await pendingFixture();
	const registry = new MonitorRegistry(f.store);
	expect(() => registry.remove(f.id)).toThrow("coverage");
	expect(registry.get(f.id)).toBeDefined();
	f.store.transaction((tx) => f.store.monitors.eventUpdate(tx, "1", "failed_no_retry"));
	expect(() => registry.remove(f.id)).toThrow("coverage");
	f.store.transaction((tx) =>
		f.store.monitors.resolveCoverage(tx, f.id, { claimId: "manual", from: at(1), to: at(2), evidence: "verified" }),
	);
	expect(registry.remove(f.id)).toBe(true);
});

test("skipped intervals remain owed after predecessor succeeds", async () => {
	const f = await pendingFixture();
	expect(f.admit(2)).toBe("1");
	f.store.transaction((tx) => {
		f.store.monitors.authoredOutputCreate(tx, "1", "Checked interval");
		f.store.monitors.eventUpdate(tx, "1", "authored_no_delivery");
	});
	f.reconcile();
	expect(f.store.monitors.coverage(f.id).pending).toEqual([]);
	expect(f.gaps()[0]?.remaining).toEqual([{ from: at(2), to: at(3) }]);
	expect(f.store.transaction((tx) => f.store.monitors.claimCoverageEscalation(tx, f.id, "2"))).toBe(true);
});

test("settled failures leave the pending scan without dropping retryable work", async () => {
	const f = await fixture();
	f.event("exhausted", 1, 2, "failed_no_retry");
	f.event("retrying", 2, 3, "failed");
	f.event("verified", 1, 2, "authored_no_delivery");
	f.reconcile();
	const state = f.store.monitors.coverage(f.monitor.monitorId);
	expect(state.pending.map((entry) => entry.eventId)).toEqual(["retrying"]);
	expect(state.gaps.map((gap) => gap.remaining)).toEqual([[], [{ from: at(2), to: at(3) }]]);
});

for (const recovery of ["eventOperatorRetry", "eventReopenGivenUp"] as const) {
	test(`${recovery} closes a retired failed interval with authored evidence exactly once`, async () => {
		const f = await fixture();
		f.event("failed", 1, 3, "failed_no_retry");
		f.reconcile();
		expect(f.store.monitors.coverage(f.monitor.monitorId).pending).toEqual([]);
		expect(f.gaps()[0]?.remaining).toEqual([{ from: at(1), to: at(3) }]);
		const recovered = f.store.transaction((tx) => f.store.monitors[recovery](tx, "failed"));
		expect(recovered).toEqual(
			recovery === "eventOperatorRetry" ? { retried: true, previousStage: "failed_no_retry" } : true,
		);
		f.store.transaction((tx) => {
			f.store.monitors.authoredOutputCreate(tx, "failed", "Checked the full interval; no changes.");
			f.store.monitors.eventUpdate(tx, "failed", "authored_no_delivery");
		});
		f.reconcile();
		f.reconcile();
		const state = f.store.monitors.coverage(f.monitor.monitorId);
		expect(state.pending).toEqual([]);
		expect(state.gaps).toHaveLength(1);
		expect(state.gaps[0]?.remaining).toEqual([]);
		expect(state.gaps[0]?.claims).toHaveLength(1);
		expect(state.claims).toHaveLength(1);
	});
}

test("late delivered settlement closes a retired failed interval with existing authored evidence exactly once", async () => {
	const f = await fixture();
	f.event("failed", 1, 3, "failed_no_retry");
	f.store.transaction((tx) =>
		f.store.monitors.authoredOutputCreate(tx, "failed", "Checked the full interval; changes reported."),
	);
	f.reconcile();
	expect(f.store.monitors.coverage(f.monitor.monitorId).pending).toEqual([]);
	expect(f.gaps()[0]?.remaining).toEqual([{ from: at(1), to: at(3) }]);
	expect(f.store.transaction((tx) => f.store.monitors.eventSettle(tx, "failed", "delivered"))).toBe(true);
	f.reconcile();
	f.reconcile();
	const state = f.store.monitors.coverage(f.monitor.monitorId);
	expect(state.pending).toEqual([]);
	expect(state.gaps).toHaveLength(1);
	expect(state.gaps[0]?.remaining).toEqual([]);
	expect(state.gaps[0]?.claims).toHaveLength(1);
	expect(state.claims).toHaveLength(1);
});

test("failed interval is closed only by fully covering successful evidence", async () => {
	const f = await fixture();
	f.event("failed", 1, 3, "failed");
	f.event("unrelated", 4, 5, "authored_no_delivery");
	f.reconcile();
	expect(f.gaps()[0]?.remaining).toEqual([{ from: at(1), to: at(3) }]);
	f.event("backfill", 0, 4, "authored_no_delivery");
	f.reconcile();
	expect(f.gaps()[0]?.remaining).toEqual([]);
	expect(f.gaps()[0]?.claims).toHaveLength(1);
	f.reconcile();
	expect(f.gaps()[0]?.claims).toHaveLength(1);
});

test("partial coverage splits, elapsed time cannot close a gap, restart preserves claims", async () => {
	const f = await fixture();
	f.event("failed", 1, 5, "failed_no_retry");
	f.event("partial", 2, 3, "authored_no_delivery");
	f.reconcile();
	expect(f.gaps()[0]?.remaining).toEqual([
		{ from: at(1), to: at(2) },
		{ from: at(3), to: at(5) },
	]);
	const before = f.gaps();
	f.store.close();
	stores.splice(stores.indexOf(f.store), 1);
	const reopened = await Store.open(f.path);
	stores.push(reopened);
	reopened.transaction((tx) => reopened.monitors.reconcileCoverage(tx, f.monitor.monitorId));
	expect(reopened.monitors.coverage(f.monitor.monitorId).gaps).toEqual(before);
	expect(reopened.monitors.coverage(f.monitor.monitorId).gaps[0]?.claims).toHaveLength(1);
});

test("SILENT cannot close a failed interval or suppress escalation", async () => {
	const f = await fixture();
	const id = f.monitor.monitorId;
	f.event("failed", 1, 3, "failed_no_retry");
	f.event("silent", 1, 3, "authored_no_delivery", "[SILENT]");
	f.reconcile();
	expect(f.gaps()[0]?.remaining).toEqual([{ from: at(1), to: at(3) }]);
	expect(f.store.monitors.coverage(id).claims).toHaveLength(0);
	expect(f.store.transaction((tx) => f.store.monitors.claimCoverageEscalation(tx, id, "failed"))).toBe(true);
	expect(() => new MonitorRegistry(f.store).remove(id)).toThrow("coverage");
	f.event("verified", 1, 3, "authored_no_delivery");
	f.reconcile();
	expect(new MonitorRegistry(f.store).remove(id)).toBe(true);
});

test("coverage flags exist only for opted-in live monitors", async () => {
	for (const enabled of [false, true]) {
		const f = await fixture(enabled);
		const id = f.monitor.monitorId;
		const key = coverageEnabledKey(id);
		expect(f.store.core.metaGet(key)).toBe(enabled ? "true" : undefined);
		expect(new MonitorRegistry(f.store).remove(id)).toBe(true);
		expect(f.store.core.metaGet(key)).toBeUndefined();
	}
});

test("quiet success, disabled and non-continuous monitors create no gaps", async () => {
	const quiet = await fixture();
	quiet.event("quiet", 1, 2, "authored_no_delivery");
	quiet.reconcile();
	expect(quiet.gaps()).toEqual([]);
	for (const [continuous, enabled] of [
		[false, true],
		[true, false],
	]) {
		const f = await fixture(continuous, enabled);
		f.event("failed", 1, 2, "failed");
		f.reconcile();
		expect(f.gaps()).toEqual([]);
	}
});

test("coverage rejects malformed and inverted explicit intervals at admission", async () => {
	const f = await fixture();
	expect(() => f.event("bad", 3, 1, "failed")).toThrow("coverage");
	expect(() =>
		f.store.transaction((tx) =>
			f.store.monitors.eventCreate(tx, {
				eventId: "missing",
				monitorId: f.monitor.monitorId,
				eventType: "poll",
				payloadJson: "{}",
				firedAt: at(1),
			}),
		),
	).toThrow("coverage");
});

test("manual evidence is bounded, journaled and idempotent without replay", async () => {
	const f = await fixture();
	f.event("failed", 1, 3, "failed_no_retry");
	const claim = { claimId: "verified", from: at(1), to: at(3), evidence: "receipt:123" };
	f.store.transaction((tx) => f.store.monitors.resolveCoverage(tx, f.monitor.monitorId, claim));
	f.store.transaction((tx) => f.store.monitors.resolveCoverage(tx, f.monitor.monitorId, claim));
	expect(f.gaps()[0]?.remaining).toEqual([]);
	expect(f.gaps()[0]?.claims).toHaveLength(1);
	expect(f.gaps()[0]?.claims[0]?.actor).toBe("socket-peer");
	expect(f.store.monitors.eventGet("failed")?.stage).toBe("failed_no_retry");
	expect(() =>
		f.store.transaction((tx) =>
			f.store.monitors.resolveCoverage(tx, f.monitor.monitorId, { ...claim, evidence: "different" }),
		),
	).toThrow("claim");
});

test("persistent escalation is atomic, deduplicated across restart, and never replays effects", async () => {
	const f = await fixture();
	const target = { platform: "discord" as const, kind: "channel" as const, conversationId: "operator" };
	new MonitorRegistry(f.store).update({ monitorId: f.monitor.monitorId, reportTo: target });
	f.event("failed", 1, 3, "failed_no_retry");
	let runs = 0;
	let notifications = 0;
	const make = (database: Store) =>
		new MonitorPropagator({
			database,
			registry: new MonitorRegistry(database),
			sessionPort: sessionPortFromScript({
				respond: async () => {
					runs++;
					throw new Error("must not replay");
				},
			}),
			memory: {} as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			notifyInbound: async () => {
				notifications++;
			},
		});
	const first = make(f.store);
	first.reconcileCoverage();
	const claimEscalated = spyOn(f.store.monitors, "claimCoverageEscalation");
	try {
		expect(f.gaps()[0]?.escalated).toBe(true);
		first.reconcileCoverage();
		expect(claimEscalated).not.toHaveBeenCalled();
	} finally {
		claimEscalated.mockRestore();
	}
	expect(notifications).toBe(1);
	expect(f.store.inbox.pendingOldest("discord/channel/operator")?.message_id).toBe("monitor-coverage:failed");
	first.dispose();
	f.store.close();
	stores.splice(stores.indexOf(f.store), 1);
	const reopened = await Store.open(f.path);
	stores.push(reopened);
	const second = make(reopened);
	second.reconcileCoverage();
	second.dispose();
	expect(notifications).toBe(1);
	expect(runs).toBe(0);
	expect(reopened.monitors.coverage(f.monitor.monitorId).gaps[0]?.remaining).toEqual([{ from: at(1), to: at(3) }]);
});

test("verified backfill is reconciled before any public escalation", async () => {
	const f = await fixture();
	new MonitorRegistry(f.store).update({
		monitorId: f.monitor.monitorId,
		reportTo: { platform: "discord", kind: "channel", conversationId: "operator" },
	});
	f.event("failed", 1, 3, "failed_no_retry");
	f.event("backfill", 0, 4, "authored_no_delivery");
	const propagator = new MonitorPropagator({
		database: f.store,
		registry: new MonitorRegistry(f.store),
		sessionPort: sessionPortFromScript({
			respond: async () => {
				throw new Error("no replay");
			},
		}),
		memory: {} as never,
		delivery: new DeliveryService(f.store),
		emit: () => {},
	});
	const claimResolved = spyOn(f.store.monitors, "claimCoverageEscalation");
	try {
		propagator.reconcileCoverage();
		expect(f.gaps()[0]?.remaining).toEqual([]);
		expect(claimResolved).not.toHaveBeenCalled();
	} finally {
		claimResolved.mockRestore();
		propagator.dispose();
	}
	expect(f.store.inbox.pendingOldest("discord/channel/operator")).toBeUndefined();
});

test("coverage pages bound both retained claims and repeated gap evidence", async () => {
	const f = await fixture();
	f.event("failed", 1, 3, "failed_no_retry");
	const state = f.store.monitors.coverage(f.monitor.monitorId);
	state.claims = Array.from({ length: 1024 }, (_, i) => ({
		claimId: String(i),
		actor: "socket-peer",
		from: at(1),
		to: at(2),
		evidence: "x".repeat(1000),
	}));
	state.gaps[0].claims = state.claims;
	expect(JSON.stringify(state).length).toBeGreaterThan(1048576);
	let offset: number | undefined = 0;
	const claims = [];
	const applied = [];
	while (offset !== undefined) {
		const page = coveragePage(state, offset);
		expect(Buffer.byteLength(JSON.stringify(page))).toBeLessThan(1048576);
		claims.push(...page.claims);
		applied.push(...page.gaps.flatMap((gap) => gap.claims));
		offset = page.nextOffset;
	}
	expect(claims).toEqual(state.claims);
	expect(applied).toEqual(state.claims);
});

test("coverage resolve requires hello, refuses declared adapters and records socket provenance", async () => {
	const f = await fixture();
	f.event("failed", 1, 3, "failed_no_retry");
	const home = homes.at(-1);
	if (!home) throw new Error("missing test home");
	const socketPath = join(home, "gateway.sock");
	new MonitorRegistry(f.store).update({ monitorId: f.monitor.monitorId, enabled: false });
	const server = await startUnixServer({
		config: {
			schemaVersion: 1,
			home,
			gjc: { agentDir: join(home, "agent") },
			configPath: join(home, "config.json"),
			socketPath,
			dbPath: f.path,
			logVerbosity: "info",
		},
		database: f.store,
		sessionPort: sessionPortFromScript({ respond: async () => "[]" }),
		onStop: () => {},
	});
	const sockets: Array<Awaited<ReturnType<typeof Bun.connect>>> = [];
	try {
		for (const mode of ["no-hello", "adapter", "operator"]) {
			const frames: Array<Record<string, unknown>> = [];
			let buffered = "";
			const socket = await Bun.connect({
				unix: socketPath,
				socket: {
					data(_socket, data) {
						buffered += Buffer.from(data).toString("utf8");
						const lines = buffered.split("\n");
						buffered = lines.pop() ?? "";
						for (const line of lines) if (line) frames.push(JSON.parse(line));
					},
				},
			});
			sockets.push(socket);
			const wait = async (predicate: (frame: Record<string, unknown>) => boolean) => {
				for (let n = 0; n < 400; n++) {
					const frame = frames.find(predicate);
					if (frame) return frame;
					await Bun.sleep(5);
				}
				throw new Error("missing RPC response");
			};
			if (mode !== "no-hello") {
				socket.write(
					`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"], ...(mode === "adapter" ? { adapter: { platform: "discord" } } : {}) } })}\n`,
				);
				await wait((frame) => frame.type === "negotiated");
			}
			if (mode === "operator") {
				for (const [id, verb, params] of [
					[
						"malformed-bounds",
						"monitor.coverage.resolve",
						{ claimId: "malformed", from: "not-a-date", to: at(3), evidence: "receipt:malformed" },
					],
					["empty-evidence", "monitor.coverage.resolve", { claimId: "empty", from: at(1), to: at(3), evidence: "" }],
					["missing-bounds", "monitor.test", { payload: {} }],
					["unresolved-gap", "monitor.remove", {}],
				] as const) {
					if (verb === "monitor.test")
						new MonitorRegistry(f.store).update({ monitorId: f.monitor.monitorId, enabled: true });
					socket.write(
						`${JSON.stringify({ v: "0.1", type: "request", id, verb, params: { monitorId: f.monitor.monitorId, ...params } })}\n`,
					);
					expect(await wait((frame) => frame.id === id)).toMatchObject({
						type: "error",
						error: { code: "invalid_params" },
					});
					if (verb === "monitor.test")
						new MonitorRegistry(f.store).update({ monitorId: f.monitor.monitorId, enabled: false });
					expect(f.gaps()[0]?.remaining).toEqual([{ from: at(1), to: at(3) }]);
				}
			}
			socket.write(
				`${JSON.stringify({ v: "0.1", type: "request", id: mode, verb: "monitor.coverage.resolve", params: { monitorId: f.monitor.monitorId, claimId: "rpc", from: at(1), to: at(3), evidence: "receipt:rpc" } })}\n`,
			);
			const reply = await wait((frame) => frame.id === mode || (mode === "no-hello" && frame.type === "error"));
			if (mode === "operator") {
				expect(reply).toMatchObject({ type: "response", result: { done: true } });
				socket.write(
					`${JSON.stringify({ v: "0.1", type: "request", id: "conflicting-claim", verb: "monitor.coverage.resolve", params: { monitorId: f.monitor.monitorId, claimId: "rpc", from: at(1), to: at(3), evidence: "receipt:conflicting" } })}\n`,
				);
				expect(await wait((frame) => frame.id === "conflicting-claim")).toMatchObject({
					type: "error",
					error: { code: "invalid_params" },
				});
				expect(f.gaps()[0]?.claims).toHaveLength(1);
				expect(f.gaps()[0]?.claims[0]?.evidence).toBe("receipt:rpc");
			} else {
				expect(reply.type).toBe("error");
				expect(f.gaps()[0]?.remaining).toHaveLength(1);
			}
		}
		expect(f.gaps()[0]?.claims[0]?.actor).toBe("socket-peer");
	} finally {
		for (const socket of sockets) socket.end();
		await server.stop();
	}
});

test("adapter monitor.test cannot mint coverage claims for a continuous-coverage monitor", async () => {
	const f = await fixture();
	f.event("failed", 1, 3, "failed_no_retry");
	const home = homes.at(-1);
	if (!home) throw new Error("missing test home");
	const socketPath = join(home, "gateway.sock");
	const server = await startUnixServer({
		config: {
			schemaVersion: 1,
			home,
			gjc: { agentDir: join(home, "agent") },
			configPath: join(home, "config.json"),
			socketPath,
			dbPath: f.path,
			logVerbosity: "info",
		},
		database: f.store,
		sessionPort: sessionPortFromScript({ respond: async () => "[]" }),
		onStop: () => {},
	});
	const frames: Array<Record<string, unknown>> = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			data(_socket, data) {
				buffered += Buffer.from(data).toString("utf8");
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) if (line) frames.push(JSON.parse(line));
			},
		},
	});
	try {
		const wait = async (predicate: (frame: Record<string, unknown>) => boolean) => {
			for (let n = 0; n < 400; n++) {
				const frame = frames.find(predicate);
				if (frame) return frame;
				await Bun.sleep(5);
			}
			throw new Error("missing RPC response");
		};
		socket.write(
			`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } } })}\n`,
		);
		await wait((frame) => frame.type === "negotiated");
		socket.write(
			`${JSON.stringify({ v: "0.1", type: "request", id: "adapter-test", verb: "monitor.test", params: { monitorId: f.monitor.monitorId, eventType: "poll", payload: { coverage: { from: at(1), to: at(3) } } } })}\n`,
		);
		expect(await wait((frame) => frame.id === "adapter-test")).toMatchObject({
			type: "error",
			error: { code: "unauthorized" },
		});
		expect(f.gaps()[0]?.remaining).toEqual([{ from: at(1), to: at(3) }]);
		expect(f.gaps()[0]?.claims).toEqual([]);
	} finally {
		socket.end();
		await server.stop();
	}
});
