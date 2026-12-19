import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease } from "@gajae-gateway/home";
import { loadConfig } from "../src/config";
import { runCensus } from "../src/ops/census";
import { LATEST_SCHEMA_VERSION, Store } from "../src/store";

const homes: string[] = [];

afterEach(async () => {
	await Promise.all(homes.splice(0).map((home) => rm(home, { recursive: true, force: true })));
});

async function fixture() {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-census-"));
	homes.push(home);
	await mkdir(join(home, "agent"));
	await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1 }));
	const path = join(home, "gateway.db");
	const database = await Store.open(path, { canonicalAgentDir: join(home, "agent") });
	database.transaction((tx) =>
		database.inbox.enqueue(tx, {
			messageId: "open-inbound",
			originKey: "discord:channel:census",
			originRefJson: JSON.stringify({ platform: "discord", kind: "channel", conversationId: "census" }),
			body: "pending",
		}),
	);
	database.transaction((tx) =>
		database.work.putLaneJob(tx, {
			jobId: "lanejob-invalid-census",
			laneKey: "census-lane",
			state: "running",
			createdAt: new Date().toISOString(),
			updatedAt: new Date().toISOString(),
			lane: { branch: "main", worktreePath: home },
			json: "{broken",
		}),
	);
	database.close();
	const raw = new Database(path);
	raw
		.query("INSERT INTO broker_quarantine(kind, subject_id, cutover_id) VALUES ('work', ?, ?)")
		.run("lanejob-invalid-census", "cutover-census");
	raw.close();
	return { home, path, config: await loadConfig({ home }) };
}

const MONITOR_WINDOW_NOW = Date.parse("2026-12-19T12:00:00.000Z");
const DAY_MS = 24 * 60 * 60_000;

function monitorFailureDetail(input: {
	readonly phase?: string;
	readonly attempt?: number;
	readonly operation?: string;
	readonly cliSubcommand?: string;
}): string {
	return `dispatch phase failed (session_bind_failed): ${JSON.stringify({
		class: "GjcCliUnavailableError",
		code: "broker_unavailable",
		cause: "timeout",
	})} ${JSON.stringify({
		phase: input.phase ?? "bind",
		...(input.operation ? { operation: input.operation } : {}),
		...(input.cliSubcommand ? { cliSubcommand: input.cliSubcommand } : {}),
		queueWaitMs: 30000,
		poolOccupancy: 8,
		attempt: input.attempt ?? 1,
	})}`;
}

function insertMonitorRows(
	path: string,
	input: {
		readonly events?: ReadonlyArray<{ readonly eventId: string; readonly firedAt: string; readonly stage?: string }>;
		readonly failures?: ReadonlyArray<{
			readonly eventId: string;
			readonly failedAt: string;
			readonly code?: string;
			readonly detail: string;
		}>;
	},
): void {
	const raw = new Database(path);
	try {
		const insertEvent = raw.prepare(
			"INSERT INTO monitor_events (event_id, monitor_id, event_type, payload_json, fired_at, stage, updated_at) VALUES (?, 'monitor-census', 'test.event', '{}', ?, ?, ?)",
		);
		for (const event of input.events ?? [])
			insertEvent.run(event.eventId, event.firedAt, event.stage ?? "delivered", event.firedAt);
		const insertFailure = raw.prepare(
			"INSERT INTO monitor_failures (event_id, code, detail, failed_at) VALUES (?, ?, ?, ?)",
		);
		for (const failure of input.failures ?? [])
			insertFailure.run(failure.eventId, failure.code ?? "session_bind_failed", failure.detail, failure.failedAt);
	} finally {
		raw.close();
	}
}

test("census is a read-only v38 view and reports quarantined invalid work by cutover id", async () => {
	const f = await fixture();
	const before = await readFile(f.path);
	const report = await runCensus(f.config);
	expect(report.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
	expect(report.authority).toEqual({
		canonicalAgentDir: join(f.home, "agent"),
		identity: `gjc:${join(f.home, "agent")}`,
	});
	expect(report.authorityCounts.openInbound).toBe(1);
	expect(report.tableCounts.inbound_messages).toBe(1);
	expect(report.quickCheck).toBe("ok");
	expect(report.leaseOwners).toHaveProperty("gateway");
	expect(report.openQuarantined["cutover-census"]).toMatchObject({ invalid: 1 });
	expect(report.authorityCounts.inspectionError).toContain("lane job state is corrupt");
	expect(await readFile(f.path)).toEqual(before);
});

test("census reports the work_journal row count and its on-disk byte size", async () => {
	const f = await fixture();
	const raw = new Database(f.path, { readonly: true });
	const { rows, jsonBytes } = raw
		.query("SELECT COUNT(*) AS rows, COALESCE(SUM(LENGTH(CAST(row_json AS BLOB))), 0) AS jsonBytes FROM work_journal")
		.get() as { rows: number; jsonBytes: number };
	const { pageSize } = raw.query("SELECT page_size AS pageSize FROM pragma_page_size()").get() as { pageSize: number };
	// SQLite builds without SQLITE_ENABLE_DBSTAT_VTAB take the documented estimate instead of page sizes.
	let hasDbstat = true;
	try {
		raw.query("SELECT 1 FROM dbstat LIMIT 1").get();
	} catch {
		hasDbstat = false;
	}
	raw.close();
	expect(rows).toBeGreaterThan(0);
	const report = await runCensus(f.config);
	expect(report.journalRowCount).toBe(rows);
	if (hasDbstat) {
		expect(report.journalByteSize).toBeGreaterThanOrEqual(jsonBytes);
		expect(report.journalByteSize % pageSize).toBe(0);
	} else {
		expect(report.journalByteSize).toBe(jsonBytes + rows * 80);
	}
});

test("census refuses while a daemon holds the gateway lease", async () => {
	const f = await fixture();
	const lease = await acquireLease(f.home, "gateway");
	try {
		await expect(runCensus(f.config)).rejects.toMatchObject({ code: "lease_held", name: "gateway" });
	} finally {
		await lease.release();
	}
});

test("main wires the census verb to the offline command", async () => {
	const f = await fixture();
	const entry = join(import.meta.dir, "../src/main.ts");
	const child = Bun.spawn([process.execPath, entry, "census"], {
		env: { ...process.env, GAJAEWAY_HOME: f.home },
		stdout: "pipe",
		stderr: "pipe",
	});
	const [exitCode, stdout, stderr] = await Promise.all([
		child.exited,
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
	]);
	expect(stderr).toBe("");
	expect(exitCode).toBe(0);
	expect(stdout).toContain(`"schemaVersion": ${LATEST_SCHEMA_VERSION}`);
});

test("census refuses a restore journal before opening the database and releases its lease", async () => {
	const f = await fixture();
	const before = await readFile(f.path);
	await writeFile(join(f.home, "restore.journal.json"), "{}\n", { mode: 0o600 });
	await expect(runCensus(f.config)).rejects.toMatchObject({ code: "restore_incomplete" });
	expect(await readFile(f.path)).toEqual(before);
	const lease = await acquireLease(f.home, "gateway");
	await lease.release();
});

test("census handles pre-v36 database without work_journal table", async () => {
	const f = await fixture();
	const raw = new Database(f.path);
	try {
		// Remove v36 migration to simulate pre-v36 database
		raw.exec("DROP TABLE work_journal");
		raw.exec("ALTER TABLE monitors DROP COLUMN publication_json");
		raw.exec("DELETE FROM schema_migrations WHERE version >= 36");
		raw.close();
		// Census should still work and report null/0 for journal metrics
		const report = await runCensus(f.config);
		expect(report.journalRowCount).toBe(0);
		expect(report.journalByteSize).toBe(0);
	} finally {
		try {
			raw.close();
		} catch {}
	}
});

test("census reports page_count, freelist_count, and freelistByteSize", async () => {
	const f = await fixture();
	const raw = new Database(f.path, { readonly: true });
	const pageSize = raw.query<{ page_size: number }, []>("PRAGMA page_size").get()?.page_size ?? 4096;
	raw.close();

	const report = await runCensus(f.config);

	expect(report.pageCount).toBeGreaterThan(0);
	expect(report.freelistCount).toBeGreaterThanOrEqual(0);
	expect(report.freelistByteSize).toBe(report.freelistCount * pageSize);
});

test("census reports the 24-hour first-attempt monitor bind failure rate and slow CLI steps", async () => {
	const f = await fixture();
	const inside = new Date(MONITOR_WINDOW_NOW - 60_000).toISOString();
	insertMonitorRows(f.path, {
		events: [
			{ eventId: "evt-ok", firedAt: inside },
			{ eventId: "evt-bind-create", firedAt: inside },
			{ eventId: "evt-bind-model", firedAt: inside },
			{ eventId: "evt-bind-retry", firedAt: inside },
			{ eventId: "evt-request-failure", firedAt: inside },
			{ eventId: "evt-skipped", firedAt: inside, stage: "skipped" },
		],
		failures: [
			{
				eventId: "evt-bind-create",
				failedAt: inside,
				detail: monitorFailureDetail({ operation: "session.create", cliSubcommand: "sdk request" }),
			},
			{
				eventId: "evt-bind-model",
				failedAt: inside,
				detail: monitorFailureDetail({ operation: "model.profile.set", cliSubcommand: "sdk request" }),
			},
			{
				eventId: "evt-bind-retry",
				failedAt: inside,
				detail: monitorFailureDetail({ attempt: 2, operation: "session.resume" }),
			},
			{
				eventId: "evt-request-failure",
				failedAt: inside,
				code: "authoring_turn_failed",
				detail: monitorFailureDetail({ phase: "request", operation: "session.prompt" }),
			},
			{
				eventId: "evt-outside",
				failedAt: new Date(MONITOR_WINDOW_NOW - DAY_MS - 1).toISOString(),
				detail: monitorFailureDetail({ operation: "session.create" }),
			},
		],
	});

	const report = await runCensus(f.config, MONITOR_WINDOW_NOW);

	expect(report.monitorFirstAttemptBind24h).toEqual({
		windowStart: new Date(MONITOR_WINDOW_NOW - DAY_MS).toISOString(),
		windowEnd: new Date(MONITOR_WINDOW_NOW).toISOString(),
		totalEvents: 5,
		firstAttemptFailures: 2,
		failureRate: 2 / 5,
		byOperation: { "model.profile.set": 1, "session.create": 1 },
		byCliSubcommand: { "sdk request": 2 },
	});
});

test("census reports zero first-attempt monitor bind failures when none occurred in the window", async () => {
	const f = await fixture();
	const inside = new Date(MONITOR_WINDOW_NOW - 60_000).toISOString();
	insertMonitorRows(f.path, {
		events: [
			{ eventId: "evt-ok-1", firedAt: inside },
			{ eventId: "evt-ok-2", firedAt: inside },
		],
		failures: [
			{
				eventId: "evt-ok-1",
				failedAt: inside,
				detail: monitorFailureDetail({ attempt: 2, operation: "session.create" }),
			},
		],
	});

	const report = await runCensus(f.config, MONITOR_WINDOW_NOW);

	expect(report.monitorFirstAttemptBind24h).toMatchObject({
		totalEvents: 2,
		firstAttemptFailures: 0,
		failureRate: 0,
		byOperation: {},
		byCliSubcommand: {},
	});
});

test("census bounds first-attempt monitor bind failures to the inclusive 24-hour window", async () => {
	const f = await fixture();
	const start = MONITOR_WINDOW_NOW - DAY_MS;
	insertMonitorRows(f.path, {
		events: [
			{ eventId: "evt-start", firedAt: new Date(start).toISOString() },
			{ eventId: "evt-before", firedAt: new Date(start - 1).toISOString() },
			{ eventId: "evt-end", firedAt: new Date(MONITOR_WINDOW_NOW).toISOString() },
			{ eventId: "evt-after", firedAt: new Date(MONITOR_WINDOW_NOW + 1).toISOString() },
		],
		failures: [
			{
				eventId: "evt-start",
				failedAt: new Date(start).toISOString(),
				detail: monitorFailureDetail({ operation: "session.create" }),
			},
			{
				eventId: "evt-before",
				failedAt: new Date(start - 1).toISOString(),
				detail: monitorFailureDetail({ operation: "session.create" }),
			},
			{
				eventId: "evt-end",
				failedAt: new Date(MONITOR_WINDOW_NOW).toISOString(),
				detail: monitorFailureDetail({ operation: "session.resume" }),
			},
			{
				eventId: "evt-after",
				failedAt: new Date(MONITOR_WINDOW_NOW + 1).toISOString(),
				detail: monitorFailureDetail({ operation: "session.create" }),
			},
		],
	});

	const report = await runCensus(f.config, MONITOR_WINDOW_NOW);

	expect(report.monitorFirstAttemptBind24h).toMatchObject({
		totalEvents: 2,
		firstAttemptFailures: 2,
		failureRate: 1,
		byOperation: { "session.create": 1, "session.resume": 1 },
	});
});
