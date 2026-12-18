import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { MonitorSpec } from "@gajae-gateway/protocol";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";

const spec: MonitorSpec = {
	name: "watch",
	trigger: { kind: "cron", schedule: "0 * * * *" },
	eventTypes: ["fixture.event"],
};
const target = { origin: { platform: "discord", kind: "channel", conversationId: "fixture" } } as const;

async function fixture(run: (registry: MonitorRegistry, reopen: () => Promise<MonitorRegistry>) => Promise<void>) {
	const dir = await mkdtemp(join(tmpdir(), "publication-"));
	const path = join(dir, "gateway.db");
	let store = await Store.open(path);
	try {
		await run(new MonitorRegistry(store), async () => {
			store.close();
			const raw = new Database(path);
			try {
				if (raw.query("SELECT 1 FROM pragma_table_info('monitors') WHERE name='publication_json'").get())
					raw.exec("ALTER TABLE monitors DROP COLUMN publication_json");
				raw.exec("DELETE FROM schema_migrations WHERE version > 43; CREATE INDEX fixture_name ON monitors(name)");
			} finally {
				raw.close();
			}
			store = await Store.open(path);
			const check = new Database(path);
			try {
				expect(check.query("SELECT 1 FROM sqlite_master WHERE name='fixture_name'").get()).not.toBeNull();
			} finally {
				check.close();
			}
			return new MonitorRegistry(store);
		});
	} finally {
		store.close();
		await rm(dir, { recursive: true, force: true });
	}
}

for (const channelTarget of [null, target]) {
	test(`legacy row infers ${channelTarget ? "target" : "owner"} without rebuilding monitors`, () =>
		fixture(async (registry, reopen) => {
			const { monitorId } = registry.add({ ...spec, channelTarget });
			expect((await reopen()).get(monitorId)?.publication).toEqual(
				channelTarget ? { kind: "target", target } : { kind: "owner" },
			);
		}));
}

test("legacy routing remains inferred until publication is explicitly set", async () => {
	const store = await Store.open(":memory:");
	try {
		const registry = new MonitorRegistry(store);
		const { monitorId } = registry.add({ ...spec, channelTarget: target });
		const stored = () => store.monitors.row(monitorId)?.publication_json;
		expect(stored()).toBeNull();
		registry.update({ monitorId, name: "renamed" });
		expect(stored()).toBeNull();
		registry.update({ monitorId, channelTarget: null });
		expect(stored()).toBeNull();
		registry.update({ monitorId, publication: { kind: "none" } });
		registry.update({ monitorId, enabled: false });
		expect(stored()).toBe(JSON.stringify({ kind: "none" }));
	} finally {
		store.close();
	}
});

test("changing legacy channelTarget updates effective publication and explicit none clears old destination", () =>
	fixture(async (registry) => {
		const { monitorId } = registry.add({ ...spec, channelTarget: target });
		registry.update({ monitorId, channelTarget: null });
		expect(registry.get(monitorId)?.publication).toEqual({ kind: "owner" });
		registry.update({ monitorId, channelTarget: target });
		expect(registry.get(monitorId)?.publication).toEqual({ kind: "target", target });
		registry.update({ monitorId, publication: { kind: "none" } });
		expect(registry.get(monitorId)).toMatchObject({ channelTarget: null, publication: { kind: "none" } });
	}));

test("migrated legacy routing supports target changes, unrelated updates, clearing, and explicit publication", () =>
	fixture(async (registry, reopen) => {
		const targetA = { ...target, mentionUserIds: ["123456789012345678"] };
		const targetB = {
			origin: { ...target.origin, conversationId: "other" },
			mentionUserIds: ["234567890123456789", "345678901234567890"],
		};
		const { monitorId } = registry.add({ ...spec, channelTarget: targetA });
		const migrated = await reopen();
		expect(migrated.get(monitorId)).toMatchObject({
			channelTarget: targetA,
			publication: { kind: "target", target: targetA },
		});

		migrated.update({ monitorId, channelTarget: targetB });
		expect(migrated.get(monitorId)).toMatchObject({
			channelTarget: targetB,
			publication: { kind: "target", target: targetB },
		});
		migrated.update({ monitorId, name: "renamed" });
		expect(migrated.get(monitorId)).toMatchObject({
			name: "renamed",
			channelTarget: targetB,
			publication: { kind: "target", target: targetB },
		});

		migrated.update({ monitorId, channelTarget: null });
		expect(migrated.get(monitorId)).toMatchObject({ channelTarget: null, publication: { kind: "owner" } });
		migrated.update({ monitorId, channelTarget: targetB });
		migrated.update({ monitorId, publication: { kind: "none" } });
		expect(migrated.get(monitorId)).toMatchObject({ channelTarget: null, publication: { kind: "none" } });
		migrated.update({ monitorId, publication: { kind: "target", target: targetA } });
		expect(migrated.get(monitorId)).toMatchObject({
			channelTarget: null,
			publication: { kind: "target", target: targetA },
		});
		migrated.update({ monitorId, enabled: false });
		expect(migrated.get(monitorId)).toMatchObject({
			enabled: false,
			channelTarget: null,
			publication: { kind: "target", target: targetA },
		});
		migrated.update({ monitorId, publication: { kind: "target", target: targetB } });
		expect(migrated.get(monitorId)).toMatchObject({
			channelTarget: null,
			publication: { kind: "target", target: targetB },
		});
		migrated.update({ monitorId, publication: { kind: "owner" } });
		expect(migrated.get(monitorId)).toMatchObject({ channelTarget: null, publication: { kind: "owner" } });
	}));

for (const [label, configuration] of Object.entries({
	falseChannelTarget: { channelTarget: false },
	emptyChannelTarget: { channelTarget: "" },
	null: { publication: null },
	string: { publication: "none" },
	array: { publication: [] },
	missingKind: { publication: {} },
	unknown: { publication: { kind: "other" } },
	noneTarget: { publication: { kind: "none", target } },
	ownerTarget: { publication: { kind: "owner", target } },
	missingTarget: { publication: { kind: "target" } },
	badOrigin: { publication: { kind: "target", target: { origin: {} } } },
	badMentions: { publication: { kind: "target", target: { ...target, mentionUserIds: false } } },
	noneConflict: { publication: { kind: "none" }, channelTarget: target },
	ownerConflict: { publication: { kind: "owner" }, channelTarget: target },
	originConflict: {
		publication: { kind: "target", target },
		channelTarget: { origin: { ...target.origin, conversationId: "other" } },
	},
	audienceConflict: {
		publication: { kind: "target", target: { ...target, mentionUserIds: ["123456789012345678"] } },
		channelTarget: target,
	},
})) {
	test(`reject invalid publication on add and update: ${label}`, () =>
		fixture(async (registry) => {
			const invalid = configuration as Partial<MonitorSpec>;
			expect(() => registry.add({ ...spec, ...invalid })).toThrow();
			const { monitorId } = registry.add(spec);
			expect(() =>
				registry.update({ monitorId, ...configuration } as Parameters<MonitorRegistry["update"]>[0]),
			).toThrow();
			expect(registry.get(monitorId)?.publication).toEqual({ kind: "owner" });
		}));
}
