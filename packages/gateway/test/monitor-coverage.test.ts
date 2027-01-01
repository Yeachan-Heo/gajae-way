import { afterEach, expect, spyOn, test } from "bun:test";
import { mkdtemp, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { isSilentOutput } from "@gajae-gateway/protocol";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import {
	MonitorRegistry,
	normalizedWatcherCheckpointSource,
	validateSpec,
	watcherCheckpointIdentity,
} from "../src/monitors/registry";
import { MonitorRuntime, submitCheckpoint } from "../src/monitors/runtime";
import * as watcherTrigger from "../src/monitors/triggers/watcher";
import * as watcherPath from "../src/monitors/triggers/watcher-path";
import { startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { coverageEnabledKey, coveragePage } from "../src/store/monitor-coverage";
import { initializeTestBrokerAuthority, sessionPortFromScript } from "./session-port.fake";

const homes: string[] = [];
const stores: Store[] = [];
afterEach(async () => {
	for (const store of stores.splice(0)) store.close();
	for (const home of homes.splice(0)) await rm(home, { recursive: true, force: true });
});
const at = (hour: number) => `2030-12-01T${String(hour).padStart(2, "0")}:00:00.000Z`;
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
			if (stage === "authored_no_delivery")
				store.monitors.authoredOutputCreate(tx, id, note, note.trim() !== "" && !isSilentOutput(note));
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

test("watcher coverage checkpoints must be direct children of the watched root", () => {
	const root = "/tmp/watcher-root";
	const spec = (source: string) => ({
		name: "watch",
		eventTypes: ["poll"],
		continuousCoverage: true,
		trigger: { kind: "watcher" as const, root, coverageCheckpoints: [{ source, from: at(1), to: at(2) }] },
	});
	expect(() => validateSpec(spec(join(root, "ready")))).not.toThrow();
	expect(() => validateSpec(spec(join(root, "nested", "ready")))).toThrow("direct child");
	expect(() => validateSpec(spec(root))).toThrow("direct child");
	expect(() => validateSpec(spec("ready"))).toThrow("direct child");
});

test("cron coverage checkpoints require minute-aligned slots of the configured schedule", () => {
	const spec = (source: string, schedule = "* * * * *", timezone?: string) => ({
		name: "cron",
		eventTypes: ["poll"],
		continuousCoverage: true,
		trigger: {
			kind: "cron" as const,
			schedule,
			...(timezone ? { timezone } : {}),
			coverageCheckpoints: [{ source, from: at(0), to: at(1) }],
		},
	});
	expect(() => validateSpec(spec("2030-01-01T00:00:00.500Z"))).toThrow("minute-aligned");
	expect(() => validateSpec(spec("2030-01-01T00:00:30.000Z"))).toThrow("minute-aligned");
	expect(() => validateSpec(spec("2026-12-01T01:30:00.000Z", "0 * * * *"))).toThrow("match a slot");
	expect(() => validateSpec(spec(at(1), "0 * * * *"))).not.toThrow();
	expect(() => validateSpec(spec("2026-12-01T00:00:00.000Z", "0 9 * * *", "Asia/Seoul"))).not.toThrow();
	expect(() => validateSpec(spec("2026-12-01T09:00:00.000Z", "0 9 * * *", "Asia/Seoul"))).toThrow("match a slot");
});

test("watcher checkpoints recover after downtime and ignore stale pre-activation files", async () => {
	const home = await mkdtemp(join(tmpdir(), "watcher-recovery-"));
	homes.push(home);
	const root = await realpath(await mkdtemp(join(tmpdir(), "watcher-root-")));
	try {
		const path = join(home, "gateway.db");
		let store = await Store.open(path);
		stores.push(store);
		const source = join(root, "ready");
		const monitor = new MonitorRegistry(store).add({
			name: "watcher",
			eventTypes: ["poll"],
			continuousCoverage: true,
			trigger: {
				kind: "watcher",
				root,
				coverageCheckpoints: [{ source, from: at(1), to: at(2) }],
			},
		});
		const calls: Array<{ monitorId: string; eventType: string; payload: unknown }> = [];
		const propagator = {
			submit: (monitorId: string, eventType: string, payload: unknown) => {
				calls.push({ monitorId, eventType, payload });
				return crypto.randomUUID();
			},
		};
		const makeRuntime = (database: Store) =>
			new MonitorRuntime({ watcherRoots: [root] } as never, new MonitorRegistry(database), propagator as never);
		const first = makeRuntime(store);
		await first.start();
		await first.stop();
		expect(calls).toEqual([]);
		store.close();
		stores.splice(stores.indexOf(store), 1);
		await writeFile(source, "ready");
		store = await Store.open(path);
		stores.push(store);
		const second = makeRuntime(store);
		await second.start();
		await second.stop();
		// The file appeared while the gateway was stopped, so recovery has no observed writer
		// provenance: do not admit it and do not settle its interval as trusted evidence.
		expect(calls).toEqual([]);
		expect(new MonitorRegistry(store).watcherCheckpointStates(monitor.monitorId)).toEqual({
			[watcherCheckpointIdentity(source, root)]: "refused",
		});
		const refusedCoverage = store.monitors.coverage(monitor.monitorId);
		expect(refusedCoverage.gaps).toEqual([
			expect.objectContaining({
				eventType: "poll",
				interval: { from: at(1), to: at(2) },
				remaining: [{ from: at(1), to: at(2) }],
				reason: "watcher_checkpoint_unverified",
			}),
		]);
		expect(refusedCoverage.claims).toEqual([]);
		expect(store.monitors.failure(refusedCoverage.gaps[0]?.eventId ?? "")?.code).toBe("watcher_checkpoint_unverified");
		const third = makeRuntime(store);
		await third.start();
		await third.stop();
		expect(calls).toEqual([]);
		expect(store.monitors.coverage(monitor.monitorId).gaps).toHaveLength(1);
		expect(store.monitors.eventRows()).toHaveLength(1);
		const staleSource = join(root, "stale");
		await writeFile(staleSource, "old");
		const stale = new MonitorRegistry(store).add({
			name: "stale-watcher",
			eventTypes: ["poll"],
			continuousCoverage: true,
			trigger: {
				kind: "watcher",
				root,
				coverageCheckpoints: [{ source: staleSource, from: at(2), to: at(3) }],
			},
		});
		expect(stale.monitorId).toBeTruthy();
		const fourth = makeRuntime(store);
		await fourth.start();
		await fourth.stop();
		expect(calls).toEqual([]);
		expect(store.monitors.coverage(stale.monitorId).gaps).toEqual([]);
		expect(store.monitors.coverage(monitor.monitorId).gaps).toHaveLength(1);
	} finally {
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher checkpoints under a symlink root admit live events and recover after restart", async () => {
	const home = await mkdtemp(join(tmpdir(), "watcher-symlink-"));
	homes.push(home);
	const realRoot = await realpath(await mkdtemp(join(tmpdir(), "watcher-symlink-root-")));
	homes.push(realRoot);
	const linkRoot = join(home, "root-link");
	await symlink(realRoot, linkRoot);
	const liveLexical = join(linkRoot, "live");
	const liveCanonical = join(realRoot, "live");
	const recoveryLexical = join(linkRoot, "recovered");
	const recoveryCanonical = join(realRoot, "recovered");
	const path = join(home, "gateway.db");
	let store = await Store.open(path);
	stores.push(store);
	try {
		const monitor = new MonitorRegistry(store).add({
			name: "symlink-watcher",
			eventTypes: ["poll"],
			continuousCoverage: true,
			trigger: {
				kind: "watcher",
				root: linkRoot,
				coverageCheckpoints: [
					{ source: liveLexical, from: at(1), to: at(2) },
					{ source: recoveryLexical, from: at(2), to: at(3) },
				],
			},
		});
		expect(monitor.trigger.kind).toBe("watcher");
		if (monitor.trigger.kind === "watcher") {
			expect(monitor.trigger.root).toBe(realRoot);
			expect(monitor.trigger.coverageCheckpoints?.map(({ source }) => source)).toEqual([
				liveCanonical,
				recoveryCanonical,
			]);
		}
		expect(new MonitorRegistry(store).watcherCheckpointStates(monitor.monitorId)).toEqual({
			[watcherCheckpointIdentity(liveCanonical, realRoot)]: "armed",
			[watcherCheckpointIdentity(recoveryCanonical, realRoot)]: "armed",
		});
		const calls: Array<{ monitorId: string; eventType: string; payload: unknown }> = [];
		const propagator = {
			submit: (monitorId: string, eventType: string, payload: unknown) => {
				calls.push({ monitorId, eventType, payload });
				return crypto.randomUUID();
			},
		};
		const makeRuntime = (database: Store) =>
			new MonitorRuntime({ watcherRoots: [linkRoot] } as never, new MonitorRegistry(database), propagator as never);
		const first = makeRuntime(store);
		await first.start();
		try {
			await writeFile(liveLexical, "live");
			for (let i = 0; i < 200 && calls.length < 1; i++) await Bun.sleep(10);
		} finally {
			await first.stop();
		}
		expect(calls).toEqual([
			{
				monitorId: monitor.monitorId,
				eventType: "poll",
				payload: { path: liveCanonical, coverage: { from: at(1), to: at(2) } },
			},
		]);
		store.close();
		stores.splice(stores.indexOf(store), 1);
		await writeFile(recoveryLexical, "recovered");
		store = await Store.open(path);
		stores.push(store);
		const second = makeRuntime(store);
		await second.start();
		await second.stop();
		expect(calls).toEqual([
			{
				monitorId: monitor.monitorId,
				eventType: "poll",
				payload: { path: liveCanonical, coverage: { from: at(1), to: at(2) } },
			},
		]);
		expect(new MonitorRegistry(store).watcherCheckpointStates(monitor.monitorId)).toEqual({
			[watcherCheckpointIdentity(liveCanonical, realRoot)]: "settled",
			[watcherCheckpointIdentity(recoveryCanonical, realRoot)]: "refused",
		});
		expect(store.monitors.coverage(monitor.monitorId).gaps).toEqual([
			expect.objectContaining({
				eventType: "poll",
				interval: { from: at(2), to: at(3) },
				remaining: [{ from: at(2), to: at(3) }],
				reason: "watcher_checkpoint_unverified",
			}),
		]);
	} finally {
		const index = stores.indexOf(store);
		if (index >= 0) {
			store.close();
			stores.splice(index, 1);
		}
	}
});

test("watcher checkpoint admission matches case-insensitive volume identities without resolving symlink leaves", async () => {
	const home = await mkdtemp(join(tmpdir(), "watcher-admission-case-"));
	homes.push(home);
	const root = await realpath(await mkdtemp(join(tmpdir(), "watcher-admission-root-")));
	homes.push(root);
	const store = await Store.open(join(home, "gateway.db"));
	stores.push(store);
	const registry = new MonitorRegistry(store);
	const declared = join(root, "READY");
	const monitor = registry.add({
		name: "case-admission",
		eventTypes: ["poll"],
		continuousCoverage: true,
		trigger: {
			kind: "watcher",
			root,
			coverageCheckpoints: [{ source: declared, from: at(1), to: at(2) }],
		},
	});
	const calls: Array<{ monitorId: string; eventType: string; payload: unknown }> = [];
	const propagator = {
		submit: (monitorId: string, eventType: string, payload: unknown) => {
			calls.push({ monitorId, eventType, payload });
			return crypto.randomUUID();
		},
	} as unknown as MonitorPropagator;
	const variant = join(root, "ready");
	expect(submitCheckpoint(registry, propagator, monitor, variant, { caseInsensitiveOverride: false })).toBeNull();
	expect(calls).toEqual([]);
	expect(submitCheckpoint(registry, propagator, monitor, variant, { caseInsensitiveOverride: true })).toBeTruthy();
	expect(calls).toEqual([
		{
			monitorId: monitor.monitorId,
			eventType: "poll",
			payload: { path: normalizedWatcherCheckpointSource(declared, root), coverage: { from: at(1), to: at(2) } },
		},
	]);

	const target = join(root, "target");
	await writeFile(target, "target");
	const linkDeclared = join(root, "LINK");
	const linkMonitor = registry.add({
		name: "case-admission-link",
		eventTypes: ["poll"],
		continuousCoverage: true,
		trigger: {
			kind: "watcher",
			root,
			coverageCheckpoints: [{ source: linkDeclared, from: at(2), to: at(3) }],
		},
	});
	await symlink(target, join(root, "link"));
	calls.length = 0;
	expect(
		submitCheckpoint(registry, propagator, linkMonitor, join(root, "link"), { caseInsensitiveOverride: true }),
	).toBeTruthy();
	expect(calls).toEqual([
		{
			monitorId: linkMonitor.monitorId,
			eventType: "poll",
			payload: { path: normalizedWatcherCheckpointSource(linkDeclared, root), coverage: { from: at(2), to: at(3) } },
		},
	]);
});

test("coverage source history preserves __proto__ alongside other sources", async () => {
	const f = await fixture();
	const registry = new MonitorRegistry(f.store);
	const trigger = (coverageCheckpoints: Array<{ source: string; from: string; to: string }>) => ({
		kind: "script" as const,
		command: ["poll"],
		intervalMs: 60_000,
		coverageCheckpoints,
	});
	const monitor = registry.add({
		name: "proto-sources",
		eventTypes: ["poll"],
		continuousCoverage: true,
		trigger: trigger([
			{ source: "__proto__", from: at(1), to: at(2) },
			{ source: "other", from: at(1), to: at(2) },
		]),
	});
	const stored = JSON.parse(f.store.core.metaGet(`monitor_coverage_sources:${monitor.monitorId}`) ?? "{}") as Record<
		string,
		{ from: string; to: string }
	>;
	expect(Object.hasOwn(stored, "__proto__")).toBe(true);
	expect(Object.hasOwn(stored, "other")).toBe(true);
	registry.update({
		monitorId: monitor.monitorId,
		trigger: trigger([
			{ source: "__proto__", from: at(1), to: at(2) },
			{ source: "other", from: at(1), to: at(2) },
			{ source: "third", from: at(2), to: at(3) },
		]),
	});
	expect(() =>
		registry.update({
			monitorId: monitor.monitorId,
			trigger: trigger([
				{ source: "__proto__", from: at(1), to: at(3) },
				{ source: "other", from: at(1), to: at(2) },
				{ source: "third", from: at(2), to: at(3) },
			]),
		}),
	).toThrow('"__proto__" interval is immutable');
	const after = JSON.parse(f.store.core.metaGet(`monitor_coverage_sources:${monitor.monitorId}`) ?? "{}") as Record<
		string,
		{ from: string; to: string }
	>;
	expect(Object.keys(after).sort()).toEqual(["__proto__", "other", "third"]);
	expect(({} as { polluted?: unknown }).polluted).toBeUndefined();
});

test("coverage checkpoint sources keep their declared interval across updates", async () => {
	const f = await fixture();
	const registry = new MonitorRegistry(f.store);
	const monitor = registry.add({
		name: "cron",
		eventTypes: ["poll"],
		continuousCoverage: true,
		trigger: {
			kind: "cron",
			schedule: "* * * * *",
			coverageCheckpoints: [{ source: at(1), from: at(0), to: at(1) }],
		},
	});
	expect(() =>
		registry.update({
			monitorId: monitor.monitorId,
			trigger: {
				kind: "cron",
				schedule: "* * * * *",
				coverageCheckpoints: [{ source: at(1), from: at(0), to: at(2) }],
			},
		}),
	).toThrow("immutable");
	expect(registry.get(monitor.monitorId)?.trigger).toEqual(monitor.trigger);
	registry.update({
		monitorId: monitor.monitorId,
		continuousCoverage: false,
		trigger: { kind: "cron", schedule: "* * * * *" },
	});
	expect(() =>
		registry.update({
			monitorId: monitor.monitorId,
			continuousCoverage: true,
			trigger: {
				kind: "cron",
				schedule: "* * * * *",
				coverageCheckpoints: [{ source: at(1), from: at(0), to: at(2) }],
			},
		}),
	).toThrow("immutable");
	expect(
		registry.update({
			monitorId: monitor.monitorId,
			continuousCoverage: true,
			trigger: {
				kind: "cron",
				schedule: "* * * * *",
				coverageCheckpoints: [{ source: at(1), from: at(0), to: at(1) }],
			},
		})?.continuousCoverage,
	).toBe(true);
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
				if (!failed) database.monitors.authoredOutputCreate(tx, eventId, "Verified bounded read.", true);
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
		f.store.monitors.authoredOutputCreate(tx, "1", "Checked interval", true);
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
			f.store.monitors.authoredOutputCreate(tx, "failed", "Checked the full interval; no changes.", true);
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
		f.store.monitors.authoredOutputCreate(tx, "failed", "Checked the full interval; changes reported.", true),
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
	expect(f.gaps()).toHaveLength(1);
	expect(f.gaps()[0]?.remaining).toEqual([{ from: at(1), to: at(3) }]);
	expect(f.store.monitors.coverage(id).claims).toHaveLength(0);
	expect(f.store.transaction((tx) => f.store.monitors.claimCoverageEscalation(tx, id, "failed"))).toBe(true);
	expect(() => new MonitorRegistry(f.store).remove(id)).toThrow("coverage");
	f.event("verified", 1, 3, "authored_no_delivery");
	f.reconcile();
	expect(new MonitorRegistry(f.store).remove(id)).toBe(true);
});

test("routine SILENT success is not a coverage failure", async () => {
	const f = await fixture();
	const id = f.monitor.monitorId;
	new MonitorRegistry(f.store).update({
		monitorId: id,
		reportTo: { platform: "discord", kind: "channel", conversationId: "operator" },
	});
	f.event("silent", 1, 2, "authored_no_delivery", "[SILENT]");
	f.event("blank", 2, 3, "authored_no_delivery", "");
	f.reconcile();
	expect(f.store.monitors.coverage(id)).toEqual({ pending: [], gaps: [], claims: [] });
	const propagator = new MonitorPropagator({
		database: f.store,
		registry: new MonitorRegistry(f.store),
		sessionPort: sessionPortFromScript({
			respond: async () => {
				throw new Error("must not replay");
			},
		}),
		memory: {} as never,
		delivery: new DeliveryService(f.store),
		emit: () => {},
	});
	const claimEscalated = spyOn(f.store.monitors, "claimCoverageEscalation");
	try {
		propagator.reconcileCoverage();
		expect(claimEscalated).not.toHaveBeenCalled();
	} finally {
		claimEscalated.mockRestore();
		propagator.dispose();
	}
	expect(f.store.inbox.pendingOldest("discord/channel/operator")).toBeUndefined();
	expect(new MonitorRegistry(f.store).remove(id)).toBe(true);
});

for (const [label, note] of [
	["silent", "[SILENT]"],
	["blank", ""],
] as const) {
	test(`upgrade reconciliation waives base-version pending ${label} state interrupted before head reconciliation`, async () => {
		const f = await fixture();
		const id = f.monitor.monitorId;
		new MonitorRegistry(f.store).update({
			monitorId: id,
			reportTo: { platform: "discord", kind: "channel", conversationId: "operator" },
		});
		// Base persisted admission pending state and the terminal authored result,
		// then stopped before base reconciliation could materialize a gap.
		f.store.transaction((tx) => {
			f.store.monitors.eventCreate(tx, {
				eventId: "base-pending",
				monitorId: id,
				eventType: "poll",
				payloadJson: JSON.stringify({ coverage: { from: at(1), to: at(2) } }),
				firedAt: at(2),
			});
			f.store.monitors.authoredOutputCreate(tx, "base-pending", note, note.trim() !== "" && !isSilentOutput(note));
			f.store.monitors.eventUpdate(tx, "base-pending", "authored_no_delivery");
		});
		expect(f.store.monitors.coverage(id).pending).toHaveLength(1);
		expect(f.gaps()).toEqual([]);
		f.store.close();
		stores.splice(stores.indexOf(f.store), 1);
		const reopened = await Store.open(f.path);
		stores.push(reopened);
		const propagator = new MonitorPropagator({
			database: reopened,
			registry: new MonitorRegistry(reopened),
			sessionPort: sessionPortFromScript({
				respond: async () => {
					throw new Error("must not replay");
				},
			}),
			memory: {} as never,
			delivery: new DeliveryService(reopened),
			emit: () => {},
		});
		const claimEscalated = spyOn(reopened.monitors, "claimCoverageEscalation");
		try {
			propagator.reconcileCoverage();
			expect(claimEscalated).not.toHaveBeenCalled();
		} finally {
			claimEscalated.mockRestore();
			propagator.dispose();
		}
		expect(reopened.monitors.coverage(id)).toEqual({ pending: [], gaps: [], claims: [] });
		expect(reopened.inbox.pendingOldest("discord/channel/operator")).toBeUndefined();
		expect(new MonitorRegistry(reopened).remove(id)).toBe(true);
	});
}

test("upgrade reconciliation preserves a materialized gap alongside base-version pending silent state", async () => {
	const f = await fixture();
	const id = f.monitor.monitorId;
	f.event("failed", 1, 3, "failed_no_retry");
	f.reconcile();
	f.store.transaction((tx) => {
		f.store.monitors.eventCreate(tx, {
			eventId: "base-silent",
			monitorId: id,
			eventType: "poll",
			payloadJson: JSON.stringify({ coverage: { from: at(1), to: at(3) } }),
			firedAt: at(3),
		});
		f.store.monitors.authoredOutputCreate(tx, "base-silent", "[SILENT]", false);
		f.store.monitors.eventUpdate(tx, "base-silent", "authored_no_delivery");
	});
	f.store.close();
	stores.splice(stores.indexOf(f.store), 1);
	const reopened = await Store.open(f.path);
	stores.push(reopened);
	reopened.transaction((tx) => reopened.monitors.reconcileCoverage(tx, id));
	const state = reopened.monitors.coverage(id);
	expect(state.pending).toEqual([]);
	expect(state.gaps).toHaveLength(1);
	expect(state.gaps[0]?.remaining).toEqual([{ from: at(1), to: at(3) }]);
	expect(state.claims).toEqual([]);
	expect(() => new MonitorRegistry(reopened).remove(id)).toThrow("coverage");
});

test("upgrade reconciliation preserves base-version pending verified evidence interrupted before reconciliation", async () => {
	const f = await fixture();
	const id = f.monitor.monitorId;
	f.event("failed", 1, 3, "failed_no_retry");
	f.reconcile();
	f.store.transaction((tx) => {
		f.store.monitors.eventCreate(tx, {
			eventId: "base-verified",
			monitorId: id,
			eventType: "poll",
			payloadJson: JSON.stringify({ coverage: { from: at(0), to: at(4) } }),
			firedAt: at(4),
		});
		f.store.monitors.authoredOutputCreate(tx, "base-verified", "Verified the full interval.", true);
		f.store.monitors.eventUpdate(tx, "base-verified", "authored_no_delivery");
	});
	f.store.close();
	stores.splice(stores.indexOf(f.store), 1);
	const reopened = await Store.open(f.path);
	stores.push(reopened);
	reopened.transaction((tx) => reopened.monitors.reconcileCoverage(tx, id));
	reopened.transaction((tx) => reopened.monitors.reconcileCoverage(tx, id));
	const state = reopened.monitors.coverage(id);
	expect(state.pending).toEqual([]);
	expect(state.gaps).toHaveLength(1);
	expect(state.gaps[0]?.remaining).toEqual([]);
	expect(state.gaps[0]?.claims).toHaveLength(1);
	expect(state.claims).toHaveLength(1);
	expect(new MonitorRegistry(reopened).remove(id)).toBe(true);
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

test("declared adapters cannot add or rewrite continuous-coverage monitors", async () => {
	const f = await fixture();
	const monitor = new MonitorRegistry(f.store).add({
		name: "coverage-cron",
		eventTypes: ["poll"],
		continuousCoverage: true,
		enabled: false,
		trigger: {
			kind: "cron",
			schedule: "* * * * *",
			coverageCheckpoints: [{ source: at(1), from: at(0), to: at(1) }],
		},
	});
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
		const request = (id: string, verb: string, params: unknown) =>
			socket.write(`${JSON.stringify({ v: "0.1", type: "request", id, verb, params })}\n`);
		request("adapter-add", "monitor.add", {
			name: "adapter-native",
			eventTypes: ["poll"],
			continuousCoverage: true,
			trigger: {
				kind: "cron",
				schedule: "* * * * *",
				coverageCheckpoints: [{ source: at(2), from: at(1), to: at(2) }],
			},
		});
		expect(await wait((frame) => frame.id === "adapter-add")).toMatchObject({
			type: "error",
			error: { code: "unauthorized" },
		});
		request("adapter-update", "monitor.update", {
			monitorId: monitor.monitorId,
			trigger: {
				kind: "cron",
				schedule: "* * * * *",
				coverageCheckpoints: [{ source: at(2), from: at(1), to: at(2) }],
			},
		});
		expect(await wait((frame) => frame.id === "adapter-update")).toMatchObject({
			type: "error",
			error: { code: "unauthorized" },
		});
		request("adapter-schedule", "monitor.update", {
			monitorId: monitor.monitorId,
			schedule: "0 * * * *",
		});
		expect(await wait((frame) => frame.id === "adapter-schedule")).toMatchObject({
			type: "error",
			error: { code: "unauthorized" },
		});
		expect(new MonitorRegistry(f.store).list().filter((entry) => entry.name === "adapter-native")).toEqual([]);
		expect(new MonitorRegistry(f.store).get(monitor.monitorId)?.trigger).toEqual(monitor.trigger);
	} finally {
		socket.end();
		await server.stop();
	}
});

test("stdio monitor.remove waits for initial watcher checkpoint recovery", async () => {
	const home = await mkdtemp(join(tmpdir(), "stdio-watcher-race-"));
	homes.push(home);
	const root = await realpath(await mkdtemp(join(tmpdir(), "stdio-watcher-root-")));
	homes.push(root);
	const source = join(root, "ready");
	const database = await Store.open(join(home, "gateway.db"));
	let monitorId: string;
	try {
		initializeTestBrokerAuthority(database, join(home, "agent"));
		monitorId = new MonitorRegistry(database).add({
			name: "stdio-race",
			eventTypes: ["poll"],
			continuousCoverage: true,
			trigger: {
				kind: "watcher",
				root,
				coverageCheckpoints: [{ source, from: at(1), to: at(2) }],
			},
		}).monitorId;
	} finally {
		database.close();
	}
	// Present now, but added while absent, so startup owns an armed checkpoint recovery.
	await writeFile(source, "ready");
	const releaseFile = join(home, "release-startup");
	const code = `
		import { existsSync } from "node:fs";
		import { join } from "node:path";
		import { startStdioServer } from "./packages/gateway/src/server/server.ts";
		import { MonitorRuntime } from "./packages/gateway/src/monitors/runtime.ts";
		import { Store } from "./packages/gateway/src/store/index.ts";
		import { attachTestBrokerOwnership, sessionPortFromScript } from "./packages/gateway/test/session-port.fake.ts";
		const home = process.env.RACE_HOME;
		const config = {
			schemaVersion: 1,
			home,
			configPath: join(home, "config.json"),
			socketPath: join(home, "gateway.sock"),
			dbPath: join(home, "gateway.db"),
			logVerbosity: "info",
			gjc: { agentDir: join(home, "agent") },
			watcherRoots: [process.env.RACE_ROOT],
		};
		const releaseFile = process.env.RACE_RELEASE;
		const originalStart = MonitorRuntime.prototype.start;
		MonitorRuntime.prototype.start = function () {
			return new Promise((resolve) => {
				const timer = setInterval(() => {
					if (!existsSync(releaseFile)) return;
					clearInterval(timer);
					resolve(undefined);
				}, 5);
			}).then(() => originalStart.call(this));
		};
		const database = await Store.open(config.dbPath);
		const port = sessionPortFromScript({ respond: async () => "[]" });
		attachTestBrokerOwnership(database, port, join(home, "agent"));
		startStdioServer({
			config,
			database,
			sessionPort: port,
			onStop: () => {
				database.close();
				process.exit(0);
			},
		});
	`;
	const child = Bun.spawn([process.execPath, "-e", code], {
		cwd: join(import.meta.dir, "../../.."),
		env: {
			...process.env,
			RACE_HOME: home,
			RACE_ROOT: root,
			RACE_RELEASE: releaseFile,
		},
		stdin: "pipe",
		stdout: "pipe",
		stderr: "pipe",
	});
	const frames: Array<Record<string, unknown>> = [];
	let buffer = "";
	const reading = (async () => {
		for await (const chunk of child.stdout) {
			buffer += Buffer.from(chunk).toString();
			let newline = buffer.indexOf("\n");
			while (newline >= 0) {
				const line = buffer.slice(0, newline);
				buffer = buffer.slice(newline + 1);
				if (line) frames.push(JSON.parse(line) as Record<string, unknown>);
				newline = buffer.indexOf("\n");
			}
		}
	})();
	const stderr = new Response(child.stderr).text();
	const waitForFrame = async (predicate: (frame: Record<string, unknown>) => boolean, label: string) => {
		for (let i = 0; i < 1000; i++) {
			const frame = frames.find(predicate);
			if (frame) return frame;
			await Bun.sleep(5);
		}
		throw new Error(`missing ${label}: ${JSON.stringify(frames)} ${await stderr}`);
	};
	const send = (frame: unknown) => {
		child.stdin.write(`${JSON.stringify(frame)}\n`);
		child.stdin.flush();
	};
	try {
		send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await waitForFrame((frame) => frame.type === "negotiated", "negotiated");
		child.stdin.write(
			`${JSON.stringify({ v: "0.1", type: "request", id: "remove", verb: "monitor.remove", params: { monitorId } })}\n${JSON.stringify({ v: "0.1", type: "request", id: "probe", verb: "monitor.list", params: {} })}\n`,
		);
		child.stdin.flush();
		await waitForFrame((frame) => frame.id === "probe", "probe");
		expect(frames.some((frame) => frame.id === "remove")).toBe(false);
		await writeFile(releaseFile, "release");
		expect(await waitForFrame((frame) => frame.id === "remove", "remove")).toMatchObject({
			type: "error",
			error: {
				code: "invalid_params",
				message: expect.stringContaining("coverage must finish"),
			},
		});
		send({ v: "0.1", type: "request", id: "shutdown", verb: "gateway.shutdown", params: {} });
		const exit = await Promise.race([child.exited, Bun.sleep(5000).then(() => "timeout" as const)]);
		expect(exit, await stderr).toBe(0);
		await reading;
	} finally {
		child.kill();
	}
	const reopened = await Store.open(join(home, "gateway.db"));
	try {
		expect(reopened.monitors.row(monitorId)).toBeDefined();
		expect(new MonitorRegistry(reopened).watcherCheckpointStates(monitorId)).toEqual({
			[watcherCheckpointIdentity(source, root)]: "refused",
		});
	} finally {
		reopened.close();
	}
});

test("watcher coverage checkpoints reject case-fold aliases on case-insensitive volumes", async () => {
	const home = await mkdtemp(join(tmpdir(), "watcher-case-alias-"));
	homes.push(home);
	const root = await realpath(await mkdtemp(join(tmpdir(), "watcher-case-root-")));
	homes.push(root);
	const store = await Store.open(join(home, "gateway.db"));
	stores.push(store);
	const registry = new MonitorRegistry(store);
	const upper = join(root, "READY");
	const lower = join(root, "ready");
	const spy = spyOn(watcherPath, "isCaseInsensitiveVolume").mockReturnValue(true);
	try {
		expect(() =>
			registry.add({
				name: "case-alias",
				eventTypes: ["poll"],
				continuousCoverage: true,
				trigger: {
					kind: "watcher",
					root,
					coverageCheckpoints: [
						{ source: upper, from: at(1), to: at(2) },
						{ source: lower, from: at(2), to: at(3) },
					],
				},
			}),
		).toThrow("unique");
		const monitor = registry.add({
			name: "case-alias-update",
			eventTypes: ["poll"],
			continuousCoverage: true,
			trigger: {
				kind: "watcher",
				root,
				coverageCheckpoints: [{ source: upper, from: at(1), to: at(2) }],
			},
		});
		expect(() =>
			registry.update({
				monitorId: monitor.monitorId,
				trigger: {
					kind: "watcher",
					root,
					coverageCheckpoints: [
						{ source: upper, from: at(1), to: at(2) },
						{ source: lower, from: at(2), to: at(3) },
					],
				},
			}),
		).toThrow("unique");
	} finally {
		spy.mockRestore();
	}
});

test("watcher coverage checkpoints reject Unicode normalization aliases on case-insensitive volumes", async () => {
	const home = await mkdtemp(join(tmpdir(), "watcher-unicode-alias-"));
	homes.push(home);
	const root = await realpath(await mkdtemp(join(tmpdir(), "watcher-unicode-root-")));
	homes.push(root);
	const store = await Store.open(join(home, "gateway.db"));
	stores.push(store);
	const registry = new MonitorRegistry(store);
	const nfc = join(root, "caf\u00e9");
	const nfd = join(root, "cafe\u0301");
	const spy = spyOn(watcherPath, "isCaseInsensitiveVolume").mockReturnValue(true);
	try {
		expect(() =>
			registry.add({
				name: "unicode-alias",
				eventTypes: ["poll"],
				continuousCoverage: true,
				trigger: {
					kind: "watcher",
					root,
					coverageCheckpoints: [
						{ source: nfc, from: at(1), to: at(2) },
						{ source: nfd, from: at(2), to: at(3) },
					],
				},
			}),
		).toThrow("unique");
		const monitor = registry.add({
			name: "unicode-admission",
			eventTypes: ["poll"],
			continuousCoverage: true,
			trigger: {
				kind: "watcher",
				root,
				coverageCheckpoints: [{ source: nfc, from: at(1), to: at(2) }],
			},
		});
		const calls: Array<{ payload: unknown }> = [];
		const propagator = {
			submit: (_monitorId: string, _eventType: string, payload: unknown) => {
				calls.push({ payload });
				return crypto.randomUUID();
			},
		} as unknown as MonitorPropagator;
		expect(submitCheckpoint(registry, propagator, monitor, nfd, { caseInsensitiveOverride: true })).toBeTruthy();
		expect(calls).toEqual([{ payload: { path: nfc, coverage: { from: at(1), to: at(2) } } }]);
		expect(submitCheckpoint(registry, propagator, monitor, nfd, { caseInsensitiveOverride: false })).toBeNull();
	} finally {
		spy.mockRestore();
	}
});

async function expectWatcherAliasReplacementAfterSettle(firstName: string, secondName: string) {
	const home = await mkdtemp(join(tmpdir(), "watcher-alias-update-"));
	homes.push(home);
	const root = await realpath(await mkdtemp(join(tmpdir(), "watcher-alias-update-root-")));
	homes.push(root);
	const store = await Store.open(join(home, "gateway.db"));
	stores.push(store);
	const registry = new MonitorRegistry(store);
	const spy = spyOn(watcherPath, "isCaseInsensitiveVolume").mockReturnValue(true);
	let propagator: MonitorPropagator | undefined;
	try {
		const first = join(root, firstName);
		const second = join(root, secondName);
		const identity = watcherCheckpointIdentity(first, root);
		const monitor = registry.add({
			name: "alias-update",
			eventTypes: ["poll"],
			continuousCoverage: true,
			trigger: {
				kind: "watcher",
				root,
				coverageCheckpoints: [{ source: first, from: at(1), to: at(2) }],
			},
		});
		expect(registry.watcherCheckpointStates(monitor.monitorId)).toEqual({ [identity]: "armed" });
		propagator = new MonitorPropagator({
			database: store,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "event-session" }),
				respond: async () => "[SILENT]",
			}),
			memory: { enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(store),
			emit: () => {},
		});
		const eventId = submitCheckpoint(registry, propagator, monitor, first, { caseInsensitiveOverride: true });
		if (!eventId) throw new Error("expected checkpoint admission");
		store.transaction((tx) => {
			store.monitors.authoredOutputCreate(tx, eventId, "Verified bounded read.", true);
			store.monitors.eventUpdate(tx, eventId, "authored_no_delivery");
			store.monitors.reconcileCoverage(tx, monitor.monitorId);
		});
		registry.setWatcherCheckpointStates(monitor.monitorId, { [first]: "settled" });
		expect(registry.watcherCheckpointStates(monitor.monitorId)).toEqual({ [identity]: "settled" });
		expect(() =>
			registry.update({
				monitorId: monitor.monitorId,
				trigger: {
					kind: "watcher",
					root,
					coverageCheckpoints: [{ source: second, from: at(2), to: at(3) }],
				},
			}),
		).toThrow("immutable");
		const updated = registry.update({
			monitorId: monitor.monitorId,
			trigger: {
				kind: "watcher",
				root,
				coverageCheckpoints: [{ source: second, from: at(1), to: at(2) }],
			},
		});
		if (!updated) throw new Error("expected updated monitor");
		expect(registry.watcherCheckpointStates(monitor.monitorId)).toEqual({ [identity]: "settled" });
		expect(submitCheckpoint(registry, propagator, updated, second, { caseInsensitiveOverride: true })).toBe(eventId);
		expect(submitCheckpoint(registry, propagator, updated, first, { caseInsensitiveOverride: true })).toBe(eventId);
		expect(store.monitors.eventRows(monitor.monitorId)).toHaveLength(1);
	} finally {
		propagator?.dispose();
		spy.mockRestore();
	}
}

test("sequential watcher case-alias replacement after settle cannot rebind coverage or re-admit", async () => {
	await expectWatcherAliasReplacementAfterSettle("READY", "ready");
});

test("sequential watcher Unicode-alias replacement after settle cannot rebind coverage or re-admit", async () => {
	await expectWatcherAliasReplacementAfterSettle("caf\u00e9", "cafe\u0301");
});

test("watcher startup refusal commits obligation and refused marker atomically across interruption", async () => {
	const home = await mkdtemp(join(tmpdir(), "watcher-refusal-atomic-"));
	homes.push(home);
	const root = await realpath(await mkdtemp(join(tmpdir(), "watcher-refusal-root-")));
	homes.push(root);
	const path = join(home, "gateway.db");
	let store = await Store.open(path);
	stores.push(store);
	const source = join(root, "ready");
	const monitor = new MonitorRegistry(store).add({
		name: "watcher-atomic-refusal",
		eventTypes: ["poll"],
		continuousCoverage: true,
		trigger: {
			kind: "watcher",
			root,
			coverageCheckpoints: [{ source, from: at(1), to: at(2) }],
		},
	});
	const calls: unknown[] = [];
	const propagator = {
		submit: (...args: unknown[]) => {
			calls.push(args);
			return crypto.randomUUID();
		},
	};
	const makeRuntime = (registry: MonitorRegistry) =>
		new MonitorRuntime({ watcherRoots: [root] } as never, registry, propagator as never);
	const first = makeRuntime(new MonitorRegistry(store));
	await first.start();
	await first.stop();
	store.close();
	stores.splice(stores.indexOf(store), 1);
	await writeFile(source, "ready");
	store = await Store.open(path);
	stores.push(store);
	const registry = new MonitorRegistry(store);
	const realSet = registry.setWatcherCheckpointStates.bind(registry);
	let interrupt = true;
	const setSpy = spyOn(registry, "setWatcherCheckpointStates").mockImplementation((monitorId, updates) => {
		if (interrupt && Object.values(updates).includes("refused")) {
			interrupt = false;
			throw new Error("simulated crash after refusal commit");
		}
		return realSet(monitorId, updates);
	});
	try {
		const interrupted = makeRuntime(registry);
		await interrupted.start();
		await interrupted.stop();
		// The obligation and refused marker committed together even though persistence of the
		// in-memory update was interrupted; a later restart must not duplicate the obligation.
		expect(registry.watcherCheckpointStates(monitor.monitorId)).toEqual({
			[watcherCheckpointIdentity(source, root)]: "refused",
		});
		expect(store.monitors.coverage(monitor.monitorId).gaps).toHaveLength(1);
		expect(store.monitors.eventRows()).toHaveLength(1);
		const restarted = makeRuntime(new MonitorRegistry(store));
		await restarted.start();
		await restarted.stop();
		expect(store.monitors.coverage(monitor.monitorId).gaps).toHaveLength(1);
		expect(store.monitors.eventRows()).toHaveLength(1);
		expect(calls).toEqual([]);
	} finally {
		setSpy.mockRestore();
	}
});

test("watcher checkpoint admissions bind each alias to its own interval", async () => {
	const home = await mkdtemp(join(tmpdir(), "watcher-alias-admission-"));
	homes.push(home);
	const root = await realpath(await mkdtemp(join(tmpdir(), "watcher-alias-root-")));
	homes.push(root);
	const store = await Store.open(join(home, "gateway.db"));
	stores.push(store);
	const registry = new MonitorRegistry(store);
	const upper = join(root, "READY");
	const lower = join(root, "ready");
	const spy = spyOn(watcherPath, "isCaseInsensitiveVolume").mockReturnValue(false);
	try {
		const monitor = registry.add({
			name: "alias-admission",
			eventTypes: ["poll"],
			continuousCoverage: true,
			trigger: {
				kind: "watcher",
				root,
				coverageCheckpoints: [
					{ source: upper, from: at(1), to: at(2) },
					{ source: lower, from: at(2), to: at(3) },
				],
			},
		});
		const calls: Array<{ payload: unknown; key: unknown; scope: unknown }> = [];
		const propagator = {
			submit: (_monitorId: string, _eventType: string, payload: unknown, key?: string, scope?: string) => {
				calls.push({ payload, key, scope });
				return crypto.randomUUID();
			},
		} as unknown as MonitorPropagator;
		expect(submitCheckpoint(registry, propagator, monitor, upper, { caseInsensitiveOverride: true })).toBeTruthy();
		expect(submitCheckpoint(registry, propagator, monitor, lower, { caseInsensitiveOverride: true })).toBeTruthy();
		expect(calls.map((call) => call.payload)).toEqual([
			{ path: upper, coverage: { from: at(1), to: at(2) } },
			{ path: lower, coverage: { from: at(2), to: at(3) } },
		]);
		expect(calls.map((call) => call.scope)).toEqual(["native", "native"]);
		expect(calls[0]?.key).not.toBe(calls[1]?.key);
	} finally {
		spy.mockRestore();
	}
});

test("cron coverage checkpoints must be after creation time and durable cursor", async () => {
	const f = await fixture();
	const registry = new MonitorRegistry(f.store);
	const nowSlot = new Date(Math.floor(Date.now() / 60_000) * 60_000).toISOString();
	expect(() =>
		registry.add({
			name: "stale-cron",
			eventTypes: ["poll"],
			continuousCoverage: true,
			trigger: {
				kind: "cron",
				schedule: "* * * * *",
				coverageCheckpoints: [{ source: nowSlot, from: at(0), to: at(1) }],
			},
		}),
	).toThrow("after the monitor creation");
	const cursorSlot = "2031-01-01T00:00:00.000Z";
	const existing = { source: cursorSlot, from: at(0), to: at(1) };
	const monitor = registry.add({
		name: "cron-cursor",
		eventTypes: ["poll"],
		continuousCoverage: true,
		trigger: { kind: "cron", schedule: "* * * * *", coverageCheckpoints: [existing] },
	});
	registry.recordCronSkip(
		monitor.monitorId,
		{ count: 1, oldest: cursorSlot, newest: cursorSlot },
		new Date().toISOString(),
	);
	const staleSlot = "2030-12-31T23:59:00.000Z";
	expect(() =>
		registry.update({
			monitorId: monitor.monitorId,
			trigger: {
				kind: "cron",
				schedule: "* * * * *",
				coverageCheckpoints: [existing, { source: staleSlot, from: at(2), to: at(3) }],
			},
		}),
	).toThrow("durable cron cursor");
	expect(() =>
		registry.update({
			monitorId: monitor.monitorId,
			trigger: {
				kind: "cron",
				schedule: "* * * * *",
				coverageCheckpoints: [existing, { source: "2031-01-01T00:01:00.000Z", from: at(2), to: at(3) }],
			},
		}),
	).not.toThrow();
});

test("cron catch-up skipping a configured checkpoint persists an unresolved coverage obligation", async () => {
	const f = await fixture();
	const registry = new MonitorRegistry(f.store);
	const monitor = registry.add({
		name: "cron-skip-coverage",
		eventTypes: ["poll"],
		continuousCoverage: true,
		trigger: {
			kind: "cron",
			schedule: "* * * * *",
			timezone: "Etc/UTC",
			coverageCheckpoints: [{ source: at(3), from: at(2), to: at(3) }],
		},
	});
	f.store.transaction((tx) => f.store.monitors.setCreatedAt(tx, monitor.monitorId, at(0)));
	const runtime = new MonitorRuntime(
		{} as never,
		registry,
		{
			submit: () => {
				throw new Error("unexpected submit");
			},
			submitSlot: () => {
				throw new Error("unexpected slot");
			},
		} as never,
		{
			now: () => new Date(at(5)),
			catchUp: { maxSlots: 1, maxAgeMs: 2 * 60 * 60 * 1000 },
		},
	);
	await runtime.start();
	await runtime.stop();
	const state = f.store.monitors.coverage(monitor.monitorId);
	expect(registry.cronState(monitor.monitorId)?.cursor).toBe("2030-12-01T04:59:00.000Z");
	expect(state.gaps).toEqual([
		expect.objectContaining({
			eventType: "poll",
			interval: { from: at(2), to: at(3) },
			remaining: [{ from: at(2), to: at(3) }],
			reason: "cron_catch_up_skipped",
		}),
	]);
	expect(state.claims).toEqual([]);
	expect(f.store.monitors.failure(state.gaps[0]?.eventId ?? "")?.code).toBe("cron_catch_up_skipped");
});

test("disabled and non-continuous native schedules create no coverage obligations", async () => {
	const f = await fixture();
	const registry = new MonitorRegistry(f.store);
	const disabled = registry.add({
		name: "disabled-cron",
		eventTypes: ["poll"],
		continuousCoverage: true,
		enabled: false,
		trigger: {
			kind: "cron",
			schedule: "* * * * *",
			timezone: "Etc/UTC",
			coverageCheckpoints: [{ source: at(3), from: at(2), to: at(3) }],
		},
	});
	const nonContinuous = registry.add({
		name: "plain-cron",
		eventTypes: ["poll"],
		trigger: { kind: "cron", schedule: "* * * * *", timezone: "Etc/UTC" },
	});
	for (const id of [disabled.monitorId, nonContinuous.monitorId])
		f.store.transaction((tx) => f.store.monitors.setCreatedAt(tx, id, at(0)));
	const runtime = new MonitorRuntime(
		{} as never,
		registry,
		{
			submit: () => crypto.randomUUID(),
			submitSlot: () => {
				throw new Error("unexpected slot");
			},
		} as never,
		{
			now: () => new Date(at(5)),
			catchUp: { maxSlots: 0, maxAgeMs: 2 * 60 * 60 * 1000 },
		},
	);
	await runtime.start();
	await runtime.stop();
	expect(f.store.monitors.coverage(disabled.monitorId)).toEqual({ pending: [], gaps: [], claims: [] });
	expect(f.store.monitors.coverage(nonContinuous.monitorId)).toEqual({ pending: [], gaps: [], claims: [] });
	expect(registry.cronState(disabled.monitorId)).toBeUndefined();
	expect(registry.cronState(nonContinuous.monitorId)?.cursor).toBe("2030-12-01T05:00:00.000Z");
	expect(f.store.monitors.eventRows()).toEqual([]);
});

test("runtime stop joins watcher startup and closes a late-registered closer", async () => {
	const home = await mkdtemp(join(tmpdir(), "watcher-startup-race-"));
	homes.push(home);
	const root = await realpath(await mkdtemp(join(tmpdir(), "watcher-startup-root-")));
	homes.push(root);
	const store = await Store.open(join(home, "gateway.db"));
	stores.push(store);
	const source = join(root, "late");
	new MonitorRegistry(store).add({
		name: "late-watcher",
		eventTypes: ["poll"],
		continuousCoverage: true,
		trigger: {
			kind: "watcher",
			root,
			coverageCheckpoints: [{ source, from: at(1), to: at(2) }],
		},
	});
	const started = Promise.withResolvers<void>();
	const release = Promise.withResolvers<() => void>();
	let closeCalls = 0;
	let capturedSignal: AbortSignal | undefined;
	const spy = spyOn(watcherTrigger, "startWatcher").mockImplementation(((...args: unknown[]) => {
		capturedSignal = args[7] as AbortSignal | undefined;
		started.resolve();
		return release.promise;
	}) as never);
	try {
		const runtime = new MonitorRuntime({ watcherRoots: [root] } as never, new MonitorRegistry(store), {
			submit: () => crypto.randomUUID(),
		} as never);
		const startup = runtime.start();
		await started.promise;
		const stopping = runtime.stop();
		expect(capturedSignal?.aborted).toBe(true);
		let stopped = false;
		void stopping.then(() => {
			stopped = true;
		});
		await Promise.resolve();
		expect(stopped).toBe(false);
		release.resolve(() => {
			closeCalls++;
		});
		await Promise.all([startup, stopping]);
		expect(closeCalls).toBe(1);
	} finally {
		spy.mockRestore();
	}
});

test("coverage accounting uses the stored deliver decision, never the note text", async () => {
	const f = await fixture();
	const create = (id: string, from: number, to: number, note: string, deliver: boolean) => {
		f.store.transaction((tx) => {
			f.store.monitors.eventCreate(tx, {
				eventId: id,
				monitorId: f.monitor.monitorId,
				eventType: "poll",
				payloadJson: JSON.stringify({ coverage: { from: at(from), to: at(to) } }),
				firedAt: at(to),
			});
			f.store.monitors.authoredOutputCreate(tx, id, note, deliver);
			f.store.monitors.eventUpdate(tx, id, "authored_no_delivery");
		});
	};
	f.event("failed", 1, 3, "failed_no_retry");
	f.reconcile();
	expect(f.gaps()[0]?.remaining).toEqual([{ from: at(1), to: at(3) }]);

	// Non-silent text with a stored deliver:false is routine success, not coverage evidence.
	create("false-real-text", 1, 3, "Checked every interval; found concrete changes.", false);
	f.reconcile();
	expect(f.gaps()[0]?.remaining).toEqual([{ from: at(1), to: at(3) }]);

	// A stored deliver:true decision counts as evidence even if the note text is a marker.
	create("true-marker-text", 1, 3, "[SILENT]", true);
	f.reconcile();
	expect(f.gaps().every((gap) => gap.remaining.length === 0)).toBe(true);
});
