import { expect, test } from "bun:test";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import {
	CONFIG_SCHEMA_VERSION,
	ENGAGEMENT_GATES,
	loadConfig,
	parseConfigFile,
	RESTART_REQUIRED_FIELDS,
} from "../src/config";
import { checkConfigFile, configCheckExitCode, defaultConfigPath, renderConfigCheck } from "../src/config-check";
import { configuredOwner } from "../src/engagement/policy";

async function configFile(body: string): Promise<string> {
	const dir = await mkdtemp(join(tmpdir(), "gajaeway-config-check-"));
	const path = join(dir, "config.json");
	await writeFile(path, body);
	return path;
}

const VALID = JSON.stringify({
	schemaVersion: 1,
	channels: {
		"1469222606497648690": { engagement: "open" },
		"1508664765415690340": {},
	},
});

test("a bootable config reports open, mention-open, and closed/default channel counts", async () => {
	const result = await checkConfigFile(await configFile(VALID));
	expect(result.ok).toBe(true);
	if (!result.ok) return;
	expect(result.channels).toHaveLength(2);
	expect(result.openChannels).toEqual(["1469222606497648690"]);
	expect(result.mentionOpenChannels).toEqual([]);
	expect(configCheckExitCode(result)).toBe(0);
	expect(renderConfigCheck(result)[1]).toContain("open 1, mention-open 0, closed/default 1");
});

test("an unknown engagement gate is rejected before a restart can strand the host", async () => {
	// The exact live break: an invalid gate value must fail the offline preflight
	// instead of the gateway exiting 1 on boot while the adapter stayed up.
	// (#31 made explicit closed and mention-gated modes valid; only unknown
	// values are rejected.)
	const path = await configFile(
		JSON.stringify({ schemaVersion: 1, channels: { "1508664765415690340": { engagement: "mention-only" } } }),
	);
	const result = await checkConfigFile(path);
	expect(result.ok).toBe(false);
	if (result.ok) return;
	expect(result.code).toBe("config_invalid");
	expect(result.message).toContain("engagement");
	expect(configCheckExitCode(result)).toBe(1);
	expect(renderConfigCheck(result)[0]).toStartWith("FAIL ");
});

test("every defined engagement gate passes the offline preflight", async () => {
	for (const gate of ENGAGEMENT_GATES) {
		const path = await configFile(
			JSON.stringify({ schemaVersion: 1, channels: { "1508664765415690340": { engagement: gate } } }),
		);
		const result = await checkConfigFile(path);
		expect(result.ok, `gate ${gate}`).toBe(true);
	}
});

const CHAT_OWNER_ORIGINS = [
	{ platform: "discord", kind: "channel", conversationId: "owner-channel" },
	{ platform: "telegram", kind: "channel", conversationId: "owner-channel" },
	{ platform: "slack", kind: "channel", conversationId: "owner-channel" },
] as const;

const NON_CHAT_OWNER_ORIGINS = [
	{ platform: "loopback", kind: "loopback", conversationId: "loopback" },
	{ platform: "monitor", kind: "eventtype", conversationId: "owner.audit" },
	{ platform: "work", kind: "task", conversationId: "owner-task" },
] as const;

test("an explicit owner is accepted on a chat origin and scoped to its platform", async () => {
	for (const origin of CHAT_OWNER_ORIGINS) {
		const ownerTarget = { origin, owner: "owner-1" };
		const path = await configFile(JSON.stringify({ schemaVersion: CONFIG_SCHEMA_VERSION, ownerTarget }));
		const config = await loadConfig({ home: dirname(path), requireFile: true });
		expect(config.ownerTarget).toEqual(ownerTarget);
		expect(configuredOwner(config)).toEqual({ platform: origin.platform, id: "owner-1" });

		const result = await checkConfigFile(path);
		expect(result.ok, origin.platform).toBe(true);
	}
});

test("a non-chat origin cannot name an explicit owner", async () => {
	for (const origin of NON_CHAT_OWNER_ORIGINS) {
		const body = { schemaVersion: CONFIG_SCHEMA_VERSION, ownerTarget: { origin, owner: "owner-1" } };
		expect(() => parseConfigFile(body), origin.platform).toThrow(
			/ownerTarget\.owner requires a discord, telegram or slack origin/,
		);

		const result = await checkConfigFile(await configFile(JSON.stringify(body)));
		expect(result.ok, origin.platform).toBe(false);
		if (result.ok) continue;
		expect(result.code).toBe("config_invalid");
		expect(result.message).toBe("ownerTarget.owner requires a discord, telegram or slack origin");
		expect(configCheckExitCode(result)).toBe(1);
	}
});

test("a non-chat origin without an owner stays valid and configures no owner", async () => {
	for (const origin of NON_CHAT_OWNER_ORIGINS) {
		const ownerTarget = { origin };
		const path = await configFile(JSON.stringify({ schemaVersion: CONFIG_SCHEMA_VERSION, ownerTarget }));
		const config = await loadConfig({ home: dirname(path), requireFile: true });
		expect(config.ownerTarget).toEqual(ownerTarget);
		expect(configuredOwner(config)).toBeNull();

		const result = await checkConfigFile(path);
		expect(result.ok, origin.platform).toBe(true);
	}
});

test("a DM ownerTarget takes its owner from peerId and still refuses an explicit owner", async () => {
	for (const platform of ["discord", "telegram", "slack"] as const) {
		const origin = { platform, kind: "dm" as const, conversationId: "owner-dm", peerId: "owner-1" };
		const path = await configFile(JSON.stringify({ schemaVersion: CONFIG_SCHEMA_VERSION, ownerTarget: { origin } }));
		const config = await loadConfig({ home: dirname(path), requireFile: true });
		expect(configuredOwner(config)).toEqual({ platform, id: "owner-1" });

		const accepted = await checkConfigFile(path);
		expect(accepted.ok, platform).toBe(true);
	}

	const origin = { platform: "discord", kind: "dm", conversationId: "owner-dm", peerId: "owner-1" };
	const body = { schemaVersion: CONFIG_SCHEMA_VERSION, ownerTarget: { origin, owner: "owner-1" } };
	expect(() => parseConfigFile(body)).toThrow(/a DM origin's peerId is the owner/);
	const result = await checkConfigFile(await configFile(JSON.stringify(body)));
	expect(result.ok).toBe(false);
	if (result.ok) return;
	expect(result.code).toBe("config_invalid");
	expect(result.message).toContain("ownerTarget.owner is only for a non-DM origin");
});

test("ownerTarget keeps rejecting malformed shapes and unusable owner ids", async () => {
	const origin = { platform: "discord", kind: "channel", conversationId: "owner-channel" };
	for (const { ownerTarget, message } of [
		{ ownerTarget: null, message: /ownerTarget must be an object/ },
		{ ownerTarget: "discord", message: /ownerTarget must be an object/ },
		{ ownerTarget: { origin, extra: true }, message: /ownerTarget may only contain origin and owner/ },
		{ ownerTarget: { origin, owner: "" }, message: /ownerTarget\.owner must be a non-empty string/ },
		{ ownerTarget: { origin, owner: 42 }, message: /ownerTarget\.owner must be a non-empty string/ },
	]) {
		const label = JSON.stringify(ownerTarget);
		expect(() => parseConfigFile({ schemaVersion: CONFIG_SCHEMA_VERSION, ownerTarget }), label).toThrow(message);

		const result = await checkConfigFile(
			await configFile(JSON.stringify({ schemaVersion: CONFIG_SCHEMA_VERSION, ownerTarget })),
		);
		expect(result.ok, label).toBe(false);
		if (result.ok) continue;
		expect(result.code).toBe("config_invalid");
		expect(result.message).toMatch(message);
	}
});

test("a removed per-channel settle window is rejected with a migration hint", async () => {
	const path = await configFile(
		JSON.stringify({ schemaVersion: 1, channels: { "1": { engagement: "open", settleWindowMs: 500 } } }),
	);
	const result = await checkConfigFile(path);
	expect(result.ok).toBe(false);
	if (result.ok) return;
	expect(result.code).toBe("config_invalid");
});

test("any present interimSpeech is rejected with a removal diagnostic", async () => {
	const message = "interimSpeech was removed; delete it from the configuration";
	for (const interimSpeech of [{ maxPerTurn: 0 }, { maxPerTurn: 1 }, {}, null, false, 0, "", [], undefined]) {
		const body = { schemaVersion: CONFIG_SCHEMA_VERSION, interimSpeech };
		expect(() => parseConfigFile(body)).toThrow(message);
		if (interimSpeech === undefined) continue;
		const result = await checkConfigFile(await configFile(JSON.stringify(body)));
		expect(result.ok).toBe(false);
		if (result.ok) continue;
		expect(result.code).toBe("config_invalid");
		expect(result.message).toBe(message);
	}
	expect(() => parseConfigFile({ schemaVersion: CONFIG_SCHEMA_VERSION })).not.toThrow();
});

test("runtime PATH settings are validated and classified as restart-required", () => {
	const config = parseConfigFile({
		schemaVersion: CONFIG_SCHEMA_VERSION,
		runtime: { path: ["~/bin", "/opt/bin"], inheritLoginPath: false },
	});
	expect(config.runtime).toEqual({ path: ["~/bin", "/opt/bin"], inheritLoginPath: false });
	expect(RESTART_REQUIRED_FIELDS).toContain("runtime");
});

test("legacy relative socketPath migrates using the old daemon working-directory semantics", async () => {
	const migrated = resolve(process.cwd(), "relative/gateway.sock");
	expect(
		parseConfigFile({ schemaVersion: CONFIG_SCHEMA_VERSION, socketPath: "relative/gateway.sock" }).socketPath,
	).toBe(migrated);
	expect(parseConfigFile({ schemaVersion: CONFIG_SCHEMA_VERSION, socketPath: "/tmp/gateway.sock" }).socketPath).toBe(
		"/tmp/gateway.sock",
	);
	const path = await configFile(
		JSON.stringify({ schemaVersion: CONFIG_SCHEMA_VERSION, socketPath: "relative/gateway.sock" }),
	);
	const result = await checkConfigFile(path);
	expect(result.ok).toBe(true);
	const dir = await mkdtemp(join(tmpdir(), "gajaeway-config-socket-legacy-"));
	await writeFile(
		join(dir, "config.json"),
		JSON.stringify({ schemaVersion: CONFIG_SCHEMA_VERSION, socketPath: "relative/gateway.sock" }),
	);
	const loaded = await loadConfig({ home: dir, requireFile: true });
	expect(loaded.socketPath).toBe(migrated);
	const overrideDir = await mkdtemp(join(tmpdir(), "gajaeway-config-socket-override-"));
	const overridden = await loadConfig({ home: overrideDir, overrides: { socketPath: "relative/gateway.sock" } });
	expect(overridden.socketPath).toBe(migrated);
});

test("outboundFileRoots takes absolute directories and is restart-required", () => {
	const config = parseConfigFile({ schemaVersion: CONFIG_SCHEMA_VERSION, outboundFileRoots: ["/srv/outbox"] });
	expect(config.outboundFileRoots).toEqual(["/srv/outbox"]);
	expect(RESTART_REQUIRED_FIELDS).toContain("outboundFileRoots");
	for (const outboundFileRoots of [["relative/outbox"], "/srv/outbox", [""]])
		expect(() => parseConfigFile({ schemaVersion: CONFIG_SCHEMA_VERSION, outboundFileRoots })).toThrow(
			/outboundFileRoots/,
		);
});

test("monitorCatchUp is a bounded, restart-required cron catch-up ceiling", () => {
	const config = parseConfigFile({
		schemaVersion: CONFIG_SCHEMA_VERSION,
		monitorCatchUp: { maxSlots: 48, maxAgeMs: 172_800_000 },
	});
	expect(config.monitorCatchUp).toEqual({ maxSlots: 48, maxAgeMs: 172_800_000 });
	expect(RESTART_REQUIRED_FIELDS).toContain("monitorCatchUp");
	for (const monitorCatchUp of [
		{ maxSlots: 0 },
		{ maxSlots: 1.5 },
		{ maxSlots: 1001 },
		{ maxAgeMs: 59_999 },
		{ maxAgeMs: 7 * 24 * 60 * 60 * 1000 + 1 },
		{ windowMs: 3_600_000 },
	])
		expect(
			() => parseConfigFile({ schemaVersion: CONFIG_SCHEMA_VERSION, monitorCatchUp }),
			JSON.stringify(monitorCatchUp),
		).toThrow(/monitorCatchUp/);
});

test("invalid runtime PATH settings fail the offline config check", async () => {
	for (const runtime of [
		{ path: [] },
		{ path: ["/ok", ""] },
		{ path: ["/ok", 1] },
		{ path: "/not-an-array" },
		{ inheritLoginPath: "yes" },
		{ path: ["/ok"], inheritLoginPath: true },
		{ unexpected: true },
	]) {
		const result = await checkConfigFile(
			await configFile(JSON.stringify({ schemaVersion: CONFIG_SCHEMA_VERSION, runtime })),
		);
		expect(result.ok, JSON.stringify(runtime)).toBe(false);
		if (!result.ok) expect(result.code).toBe("config_invalid");
	}
});

test("an in-memory database path is refused before a gateway can boot without restore identity", async () => {
	const path = await configFile(JSON.stringify({ schemaVersion: CONFIG_SCHEMA_VERSION, dbPath: ":memory:" }));
	const result = await checkConfigFile(path);
	expect(result.ok).toBe(false);
	if (result.ok) return;
	expect(result.code).toBe("config_invalid");
	expect(result.message).toContain("dbPath must be a durable database file");
	expect(configCheckExitCode(result)).toBe(1);
	// The CLI override is the other public admission boundary for the same field.
	const home = await mkdtemp(join(tmpdir(), "gajaeway-config-memory-"));
	await expect(loadConfig({ home, overrides: { dbPath: ":memory:" } })).rejects.toThrow(
		"dbPath must be a durable database file",
	);
});

test("malformed JSON is reported as not_json rather than crashing", async () => {
	const result = await checkConfigFile(await configFile('{"schemaVersion": 1,}'));
	expect(result.ok).toBe(false);
	if (result.ok) return;
	expect(result.code).toBe("not_json");
	expect(configCheckExitCode(result)).toBe(1);
});

test("a missing file is reported as unreadable, not as a valid config", async () => {
	const result = await checkConfigFile(join(tmpdir(), "gajaeway-absent-config-should-not-exist.json"));
	expect(result.ok).toBe(false);
	if (result.ok) return;
	expect(result.code).toBe("unreadable");
});

test("the default path follows GAJAEWAY_HOME", () => {
	expect(defaultConfigPath({ GAJAEWAY_HOME: "/tmp/home" } as NodeJS.ProcessEnv)).toBe("/tmp/home/config.json");
});
