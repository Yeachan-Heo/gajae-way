import { describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { MonitorRegistry, reconcileCliMonitorOverrides } from "../src/monitors/registry";
import { Store } from "../src/store";

const BASE_SPEC = {
	name: "hourly-digest",
	trigger: { kind: "cron", schedule: "0 9 * * *" },
	eventTypes: ["digest.hourly"],
	enabled: false,
} as const;

async function withFixture(body: (context: { store: Store; agentDir: string }) => Promise<void>): Promise<void> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-monitor-overrides-"));
	const agentDir = join(home, "agent");
	await mkdir(agentDir, { recursive: true });
	await writeFile(
		join(agentDir, "models.yml"),
		[
			"profiles:",
			"  agy-balanced:",
			"    model_mapping: { default: 'google-antigravity/gemini-4-pro:high' }",
			"  gjc-only:",
			"    model_mapping: { default: 'openai-codex/gpt-6-luna:high' }",
		].join("\n"),
	);
	const store = await Store.open(join(home, "gateway.db"));
	try {
		await body({ store, agentDir });
	} finally {
		store.close();
		await rm(home, { recursive: true, force: true });
	}
}

describe("agy monitor overrides", () => {
	test("monitor add and update reject model and serviceTier overrides the agy engine cannot serve", async () => {
		await withFixture(async ({ store, agentDir }) => {
			const registry = new MonitorRegistry(store, { engine: "agy", agentDir });
			expect(() => registry.add({ ...BASE_SPEC, serviceTier: "priority" })).toThrow(/not supported by the agy engine/);
			expect(() => registry.add({ ...BASE_SPEC, serviceTier: "flex" })).toThrow(/not supported by the agy engine/);
			expect(() => registry.add({ ...BASE_SPEC, model: "openai/gpt-6-luna" })).toThrow(/targets another provider/);
			expect(() => registry.add({ ...BASE_SPEC, model: { preset: "gjc-only" } })).toThrow(
				/not supported by the agy engine/,
			);

			const compatible = registry.add({
				...BASE_SPEC,
				serviceTier: "auto",
				model: { preset: "agy-balanced" },
			});
			expect(compatible.serviceTier).toBe("auto");
			expect(compatible.model).toEqual({ preset: "agy-balanced" });

			expect(() => registry.update({ monitorId: compatible.monitorId, serviceTier: "priority" })).toThrow(
				/not supported by the agy engine/,
			);
			expect(() => registry.update({ monitorId: compatible.monitorId, model: "openai/gpt-6-luna" })).toThrow(
				/targets another provider/,
			);
			expect(() => registry.update({ monitorId: compatible.monitorId, model: { preset: "gjc-only" } })).toThrow(
				/not supported by the agy engine/,
			);
			expect(
				registry.update({
					monitorId: compatible.monitorId,
					model: "gemini-4-neon-high",
					serviceTier: "default",
				}),
			).toMatchObject({ model: "gemini-4-neon-high", serviceTier: "default" });
			expect(
				registry.update({
					monitorId: compatible.monitorId,
					model: undefined,
					serviceTier: undefined,
				}),
			).toMatchObject({ serviceTier: undefined });
			expect(registry.get(compatible.monitorId)?.model).toBeUndefined();
		});
	});

	test("GJC registries keep accepting GJC-only monitor overrides", async () => {
		await withFixture(async ({ store, agentDir }) => {
			const registry = new MonitorRegistry(store, { engine: "gjc", agentDir });
			const created = registry.add({
				...BASE_SPEC,
				serviceTier: "priority",
				model: "openai/gpt-6-luna",
			});
			expect(created.serviceTier).toBe("priority");
			expect(created.model).toBe("openai/gpt-6-luna");
		});
	});

	test("cutover clears only unsupported persisted monitor overrides", async () => {
		await withFixture(async ({ store, agentDir }) => {
			const gjc = new MonitorRegistry(store, { engine: "gjc", agentDir });
			const incompatible = gjc.add({
				...BASE_SPEC,
				name: "gjc-monitor",
				model: "openai/gpt-6-luna",
				serviceTier: "priority",
			});
			const compatible = gjc.add({
				...BASE_SPEC,
				name: "agy-monitor",
				model: { preset: "agy-balanced" },
				serviceTier: "auto",
			});
			const logs: string[] = [];
			expect(reconcileCliMonitorOverrides("agy", store, agentDir, (line) => logs.push(line))).toEqual({
				checked: 2,
				clearedTiers: 1,
				clearedModels: 1,
			});
			expect(logs).toEqual(
				expect.arrayContaining([
					expect.stringContaining(`agy_monitor_override_cleared monitor=${incompatible.monitorId} field=serviceTier`),
					expect.stringContaining(`agy_monitor_override_cleared monitor=${incompatible.monitorId} field=model`),
				]),
			);
			const agy = new MonitorRegistry(store, { engine: "agy", agentDir });
			const cleared = agy.get(incompatible.monitorId);
			expect(cleared?.model).toBeUndefined();
			expect(cleared?.serviceTier).toBeUndefined();
			const kept = agy.get(compatible.monitorId);
			expect(kept?.model).toEqual({ preset: "agy-balanced" });
			expect(kept?.serviceTier).toBe("auto");
		});
	});
});
