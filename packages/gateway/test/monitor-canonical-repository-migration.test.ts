import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { MonitorRegistry } from "../src/monitors/registry";
import { LATEST_SCHEMA_VERSION, Store } from "../src/store";

test("schema 67 databases migrate cleanly to nullable monitor canonical repository identity", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-canonical-repo-migration-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const registry = new MonitorRegistry(initial);
		const created = registry.add({
			name: "repo-followup-legacy",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["repo-followup.legacy.hourly"],
		});
		initial.close();

		const legacy = new Database(path);
		try {
			legacy.exec(`
				ALTER TABLE monitors DROP COLUMN canonical_repository;
				DELETE FROM schema_migrations WHERE version = 68;
			`);
			expect(legacy.query("SELECT MAX(version) AS version FROM schema_migrations").get()).toEqual({ version: 67 });
			expect(
				legacy
					.query("PRAGMA table_info(monitors)")
					.all()
					.some((column) => (column as { name: string }).name === "canonical_repository"),
			).toBe(false);
		} finally {
			legacy.close();
		}

		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(LATEST_SCHEMA_VERSION).toBe(68);
			expect(upgraded.monitors.row(created.monitorId)?.canonical_repository).toBeNull();
			const upgradedRegistry = new MonitorRegistry(upgraded);
			expect(upgradedRegistry.get(created.monitorId)?.canonicalRepository).toBeUndefined();
		} finally {
			upgraded.close();
		}

		const reopened = await Store.open(path);
		try {
			const reopenedRegistry = new MonitorRegistry(reopened);
			const bound = reopenedRegistry.update({
				monitorId: created.monitorId,
				canonicalRepository: "https://github.com/Acme/Clawhip.git",
			});
			expect(bound?.canonicalRepository).toBe("acme/clawhip");
			expect(reopened.monitors.row(created.monitorId)?.canonical_repository).toBe("acme/clawhip");
			expect(() =>
				reopenedRegistry.update({
					monitorId: created.monitorId,
					canonicalRepository: "clawhip",
				}),
			).toThrow("canonicalRepository");
		} finally {
			reopened.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("monitor creation accepts canonical repository URL, SCP remote and local path forms", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-canonical-repo-forms-"));
	const path = join(directory, "gateway.db");
	try {
		const store = await Store.open(path);
		try {
			const registry = new MonitorRegistry(store);
			for (const [label, canonicalRepository] of [
				["url", "https://github.com/Acme/Clawhip.git"],
				["scp", "git@github.com:Acme/Clawhip.git"],
				["host", "github.com:Acme/Clawhip"],
				["local", "/srv/repos/Acme/Clawhip"],
			] as const) {
				const record = registry.add({
					name: `repo-followup-${label}`,
					trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
					eventTypes: [`repo-followup.${label}.hourly`],
					canonicalRepository,
				});
				expect(record.canonicalRepository).toBe("acme/clawhip");
				expect(store.monitors.row(record.monitorId)?.canonical_repository).toBe("acme/clawhip");
			}
			expect(() =>
				registry.add({
					name: "repo-followup-bad",
					trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
					eventTypes: ["repo-followup.bad.hourly"],
					canonicalRepository: "clawhip",
				}),
			).toThrow("canonicalRepository");
		} finally {
			store.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
