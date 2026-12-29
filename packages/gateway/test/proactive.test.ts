import { expect, test } from "bun:test";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type GatewayConfig, loadConfig, parseConfigFile } from "../src/config";
import { resolveChannelPolicy } from "../src/engagement/policy";
import { DEFAULT_MEMORY_MONITORS, seedMonitors, WORKDAY_MONITOR } from "../src/monitors/defaults";
import { MONITOR_INSTRUCTION_MAX_LENGTH, MonitorRegistry } from "../src/monitors/registry";
import { PersonaLoader } from "../src/persona/persona";
import { Store } from "../src/store";

async function withHome(run: (home: string) => Promise<void>): Promise<void> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-proactive-"));
	try {
		await run(home);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}

test("a platform-wide channel entry applies only where nothing more specific does", () => {
	const config = {
		channels: { "slack:*": { engagement: "open" }, "slack:C-QUIET": { engagement: "closed" } },
	} as unknown as GatewayConfig;
	const policy = (platform: "slack" | "discord", conversationId: string, parentId?: string) =>
		resolveChannelPolicy({ platform, conversationId, ...(parentId ? { parentId } : {}) }, config)?.engagement;
	expect(policy("slack", "C-ANY")).toBe("open");
	expect(policy("slack", "C-QUIET")).toBe("closed");
	expect(policy("slack", "C-QUIET:1.2", "C-QUIET")).toBe("closed");
	expect(policy("discord", "1")).toBeUndefined();
});

test("proactive reaches the loaded config and must be a boolean", async () => {
	await withHome(async (home) => {
		await Bun.write(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, proactive: true }));
		expect((await loadConfig({ home })).proactive).toBe(true);
	});
	expect(() => parseConfigFile({ schemaVersion: 1, proactive: "yes" })).toThrow("proactive must be a boolean");
});

test("the workday monitor is seeded once, keeps its note internal, and stays removed", async () => {
	await withHome(async (home) => {
		const database = await Store.open(join(home, "gateway.db"));
		try {
			const registry = new MonitorRegistry(database);
			const specs = [...DEFAULT_MEMORY_MONITORS, WORKDAY_MONITOR];
			expect(seedMonitors(registry, database, specs)).toBe(specs.length);
			const workday = registry.list().find((monitor) => monitor.name === "workday");
			expect(workday?.publication).toEqual({ kind: "none" });
			expect(workday?.instruction?.length).toBeLessThanOrEqual(MONITOR_INSTRUCTION_MAX_LENGTH);
			registry.remove(workday?.monitorId ?? "");
			expect(seedMonitors(registry, database, specs)).toBe(0);
		} finally {
			database.close();
		}
	});
});

test("a persona workspace carries the workplace skill and points to it", async () => {
	await withHome(async (home) => {
		const persona = new PersonaLoader(home);
		await persona.ensureWorkspace();
		const skill = await readFile(join(home, "workspace", ".gjc", "skills", "workplace", "SKILL.md"), "utf8");
		expect(skill).toContain("name: workplace");
		expect(await persona.systemPreamble()).toContain("/skill:workplace");
	});
});
