import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, readdir, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease, homeLayout } from "@gajae-gateway/home";
import { loadConfig } from "../src/config";
import { MonitorRegistry } from "../src/monitors/registry";
import { runCensus } from "../src/ops/census";
import { runCutover } from "../src/ops/cutover";
import { runMigrate } from "../src/ops/migrate";
import { LATEST_SCHEMA_VERSION, Store } from "../src/store";

const homes: string[] = [];

afterEach(async () => {
	await Promise.all(homes.splice(0).map((home) => rm(home, { recursive: true, force: true })));
});

async function schema64Fixture() {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-migrate-"));
	homes.push(root);
	const home = join(root, "home");
	const oldAgent = join(root, "old-agent");
	const targetAgent = join(root, "target-agent");
	await Promise.all([mkdir(home), mkdir(oldAgent), mkdir(targetAgent)]);
	const canonicalTarget = await realpath(targetAgent);
	await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, gjc: { agentDir: canonicalTarget } }));
	const layout = homeLayout(home);
	const database = await Store.open(layout.db, { canonicalAgentDir: await realpath(oldAgent) });
	const monitor = new MonitorRegistry(database).add({
		name: "migrate-fixture",
		trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
		eventTypes: ["migrate.tick"],
	});
	const eventId = `evt-${crypto.randomUUID()}`;
	database.transaction((tx) =>
		database.monitors.eventCreate(tx, {
			eventId,
			monitorId: monitor.monitorId,
			eventType: "migrate.tick",
			payloadJson: "{}",
			firedAt: "2026-01-01T00:00:00.000Z",
		}),
	);
	database.close();
	const raw = new Database(layout.db);
	try {
		raw.exec("DROP TABLE monitor_first_attempt_bind_observations; DELETE FROM schema_migrations WHERE version >= 65;");
		expect(raw.query("SELECT MAX(version) AS version FROM schema_migrations").get()).toEqual({ version: 64 });
	} finally {
		raw.close();
	}
	return {
		home,
		oldAgent,
		targetAgent,
		canonicalTarget,
		layout,
		eventId,
		config: await loadConfig({ home }),
	};
}

test("migrate backs up and upgrades schema 64 while preserving recorded authority", async () => {
	const f = await schema64Fixture();
	const code = await runMigrate(f.config);
	expect(code).toBe(0);
	const backups = await readdir(f.layout.backupsDir);
	const backupName = backups.find((name) =>
		new RegExp(`^pre-migrate-schema-64-to-${LATEST_SCHEMA_VERSION}-.*\\.db$`).test(name),
	);
	expect(backupName).toBeDefined();
	const backup = await Store.openReadonly(join(f.layout.backupsDir, backupName as string));
	try {
		expect(backup.schemaVersion).toBe(64);
		expect(backup.core.quickCheckDetail()).toBe("ok");
		expect(backup.bindings.authority?.canonicalAgentDir).toBe(await realpath(f.oldAgent));
	} finally {
		backup.close();
	}
	const live = await Store.openReadonly(f.layout.db);
	try {
		expect(live.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(live.bindings.authority?.canonicalAgentDir).toBe(await realpath(f.oldAgent));
		expect(live.monitors.eventGet(f.eventId)).toBeDefined();
	} finally {
		live.close();
	}
	const raw = new Database(f.layout.db, { readonly: true });
	try {
		expect(
			raw
				.query("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'monitor_first_attempt_bind_observations'")
				.get(),
		).toBeTruthy();
		expect(raw.query("SELECT version FROM schema_migrations WHERE version >= 64 ORDER BY version").values()).toEqual([
			[64],
			[65],
			[66],
			[67],
			[68],
			[69],
			[70],
			[71],
			[72],
			[73],
			[74],
			[75],
			[76],
		]);
	} finally {
		raw.close();
	}
	expect(await runMigrate(f.config)).toBe(0);
	expect((await readdir(f.layout.backupsDir)).filter((name) => name.startsWith("pre-migrate-"))).toHaveLength(1);
});

test("documented stopped-gateway schema-64 cutover sequence migrates before census and cutover", async () => {
	const f = await schema64Fixture();
	expect(await runMigrate(f.config)).toBe(0);
	const census = await runCensus(f.config);
	expect(census.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
	expect(await runCutover({ config: f.config, agentDir: f.targetAgent })).toBe(0);
	const live = await Store.openReadonly(f.layout.db);
	try {
		expect(live.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(live.bindings.authority).toEqual({
			canonicalAgentDir: f.canonicalTarget,
			identity: `gjc:${f.canonicalTarget}`,
		});
	} finally {
		live.close();
	}
});

test("migrate refuses a held gateway lease before writing a backup or migrating", async () => {
	const f = await schema64Fixture();
	const before = await readFile(f.layout.db);
	const lease = await acquireLease(f.home, "gateway");
	try {
		expect(await runMigrate(f.config)).toBe(1);
	} finally {
		await lease.release();
	}
	expect(await readFile(f.layout.db)).toEqual(before);
	await expect(readdir(f.layout.backupsDir)).rejects.toThrow();
});
