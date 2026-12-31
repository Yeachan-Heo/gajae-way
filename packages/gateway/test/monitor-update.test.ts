import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { MonitorRegistry } from "../src/monitors/registry";
import { startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { coverageEnabledKey } from "../src/store/monitor-coverage";
import { sessionPortFromScript } from "./session-port.fake";

const at = (hour: number) => `2030-12-01T${String(hour).padStart(2, "0")}:00:00.000Z`;

test("monitor update changes a cron schedule without replacing identity or event history", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-update-"));
	let database: Store | undefined;
	try {
		database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const created = registry.add({
			name: "schedule-change",
			trigger: { kind: "cron", schedule: "*/30 * * * *" },
			eventTypes: ["schedule.changed"],
			enabled: false,
		});
		const before = registry.get(created.monitorId);
		if (!before) throw new Error("new monitor was not persisted");
		const eventId = crypto.randomUUID();
		database!.transaction((tx) =>
			database!.monitors.eventCreate(tx, {
				eventId,
				monitorId: created.monitorId,
				eventType: "schedule.changed",
				payloadJson: "{}",
				firedAt: "2026-09-25T10:00:00.000Z",
			}),
		);

		const updated = registry.update({ monitorId: created.monitorId, schedule: "0 */2 * * *" });

		expect(updated).toMatchObject({
			monitorId: before.monitorId,
			createdAt: before.createdAt,
			trigger: { kind: "cron", schedule: "0 */2 * * *" },
			enabled: false,
		});
		if (!updated) throw new Error("monitor update removed the monitor");
		expect(registry.list()).toEqual([updated]);
		expect(database.monitors.eventRows(created.monitorId, "newest", true).map((event) => event.event_id)).toEqual([
			eventId,
		]);
	} finally {
		database?.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("monitor.update RPC preserves identity and monitor.inspect reads schedule and publication changes", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-update-rpc-"));
	let database: Store | undefined;
	let server: Awaited<ReturnType<typeof startUnixServer>> | undefined;
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const operatorToken = "a1".repeat(32);
	const previousVerifier = process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
	process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = createHash("sha256").update(operatorToken).digest("hex");
	try {
		database = await Store.open(join(home, "gateway.db"));
		const monitor = new MonitorRegistry(database).add({
			name: "rpc-schedule-change",
			trigger: { kind: "cron", schedule: "*/30 * * * *" },
			eventTypes: ["rpc.schedule.changed"],
			channelTarget: { origin: { platform: "discord", kind: "channel", conversationId: "old-room" } },
			enabled: false,
		});
		const socketPath = join(home, "gateway.sock");
		server = await startUnixServer({
			config: {
				schemaVersion: 1,
				home,
				gjc: { agentDir: join(home, "agent") },
				configPath: join(home, "config.json"),
				socketPath,
				dbPath: join(home, "gateway.db"),
				logVerbosity: "info",
			},
			database,
			sessionPort: sessionPortFromScript({ respond: async () => "[]" }),
			onStop: () => {},
		});

		const frames: Array<Record<string, unknown>> = [];
		let buffered = "";
		const connectedSocket = await Bun.connect({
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
		socket = connectedSocket;
		const waitFor = async (predicate: (frame: Record<string, unknown>) => boolean, label: string) => {
			for (let attempt = 0; attempt < 400; attempt++) {
				const frame = frames.find(predicate);
				if (frame) return frame;
				await Bun.sleep(5);
			}
			throw new Error(`no ${label} response`);
		};
		connectedSocket.write(
			`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"], operatorToken } })}\n`,
		);
		await waitFor((frame) => frame.type === "negotiated", "negotiation");
		const request = async (id: string, verb: string, params: Record<string, unknown>) => {
			connectedSocket.write(`${JSON.stringify({ v: "0.1", type: "request", id, verb, params })}\n`);
			return await waitFor((frame) => frame.id === id, verb);
		};

		const update = await request("update", "monitor.update", {
			monitorId: monitor.monitorId,
			schedule: "0 */2 * * *",
			contextRollTokens: 100_000,
			publication: { kind: "none" },
			reportTo: { platform: "discord", kind: "channel", conversationId: "report-room" },
		});
		expect(update).toMatchObject({ type: "response", result: { monitorId: monitor.monitorId } });
		const inspected = await request("inspect", "monitor.inspect", { monitorId: monitor.monitorId });
		expect(inspected).toMatchObject({
			type: "response",
			result: {
				monitor: {
					monitorId: monitor.monitorId,
					trigger: { kind: "cron", schedule: "0 */2 * * *" },
					contextRollTokens: 100_000,
					publication: { kind: "none" },
					channelTarget: null,
					reportTo: { platform: "discord", kind: "channel", conversationId: "report-room" },
				},
			},
		});
		const listed = await request("list", "monitor.list", {});
		expect(listed).toMatchObject({
			result: { monitors: [{ monitorId: monitor.monitorId, contextRollTokens: 100_000 }], invalid: [] },
		});
		const cleared = await request("clear-budget", "monitor.update", {
			monitorId: monitor.monitorId,
			contextRollTokens: null,
		});
		expect(cleared).toMatchObject({ type: "response", result: { monitorId: monitor.monitorId } });
		const inspectedCleared = await request("inspect-cleared", "monitor.inspect", { monitorId: monitor.monitorId });
		expect(inspectedCleared).toMatchObject({
			type: "response",
			result: { monitor: { monitorId: monitor.monitorId, publication: { kind: "none" }, channelTarget: null } },
		});
		expect((inspectedCleared.result as { monitor: Record<string, unknown> }).monitor).not.toHaveProperty(
			"contextRollTokens",
		);
		expect(database.monitors.rows()[0]?.context_roll_tokens).toBeNull();
		const origin = { platform: "discord", kind: "channel", conversationId: "delivery" };
		const spec = {
			name: "default-report",
			trigger: { kind: "cron", schedule: "0 * * * *" },
			eventTypes: ["rpc.report"],
			channelTarget: { origin },
			enabled: false,
		};
		expect(await request("default", "monitor.add", spec)).toMatchObject({
			result: { monitorId: expect.any(String), reportTo: origin },
		});
		expect(await request("explicit", "monitor.add", { ...spec, name: "explicit", reportTo: origin })).toMatchObject({
			result: { monitorId: expect.any(String), reportTo: origin },
		});
		expect(await request("silent", "monitor.add", { ...spec, name: "silent", reportTo: null })).toMatchObject({
			result: { monitorId: expect.any(String), reportTo: null },
		});
	} finally {
		socket?.end();
		await server?.stop();
		database?.close();
		if (previousVerifier === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
		else process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = previousVerifier;
		await rm(home, { recursive: true, force: true });
	}
});

test("contextRollTokens validates bounds and round-trips set, omitted and cleared updates", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-context-roll-registry-"));
	const path = join(home, "gateway.db");
	let database: Store | undefined;
	try {
		database = await Store.open(path);
		let registry = new MonitorRegistry(database);
		const spec = {
			name: "context-roll",
			trigger: { kind: "cron", schedule: "0 */6 * * *" },
			eventTypes: ["context.tick"],
		} as const;
		for (const contextRollTokens of [0, 9999, 1.5, 2_000_001, "10000", null])
			expect(() => registry.add({ ...spec, contextRollTokens: contextRollTokens as number })).toThrow(
				"monitor contextRollTokens is invalid",
			);
		const monitor = registry.add({ ...spec, contextRollTokens: 10_000 });
		expect(registry.get(monitor.monitorId)).toEqual(registry.list().find((row) => row.monitorId === monitor.monitorId));
		expect(registry.get(monitor.monitorId)?.contextRollTokens).toBe(10_000);
		expect(database.monitors.rows()[0]?.context_roll_tokens).toBe(10_000);
		for (const contextRollTokens of [0, 9999, 1.5, 2_000_001, "10000"])
			expect(() =>
				registry.update({ monitorId: monitor.monitorId, contextRollTokens: contextRollTokens as number }),
			).toThrow("monitor contextRollTokens is invalid");
		expect(registry.get(monitor.monitorId)?.contextRollTokens).toBe(10_000);
		expect(registry.update({ monitorId: monitor.monitorId, contextRollTokens: 2_000_000 })?.contextRollTokens).toBe(
			2_000_000,
		);
		expect(registry.update({ monitorId: monitor.monitorId, name: "renamed" })?.contextRollTokens).toBe(2_000_000);
		database.close();
		database = await Store.open(path);
		registry = new MonitorRegistry(database);
		expect(registry.get(monitor.monitorId)?.contextRollTokens).toBe(2_000_000);
		expect(
			registry.update({ monitorId: monitor.monitorId, contextRollTokens: undefined })?.contextRollTokens,
		).toBeUndefined();
		expect(database.monitors.rows()[0]?.context_roll_tokens).toBeNull();
		database.close();
		database = await Store.open(path);
		expect(new MonitorRegistry(database).get(monitor.monitorId)?.contextRollTokens).toBeUndefined();
		registry = new MonitorRegistry(database);
		registry.update({ monitorId: monitor.monitorId, contextRollTokens: 10_000 });
		expect(
			registry.update({ monitorId: monitor.monitorId, contextRollTokens: null })?.contextRollTokens,
		).toBeUndefined();
		expect(database.monitors.rows()[0]?.context_roll_tokens).toBeNull();
		database.close();
		database = await Store.open(path);
		expect(new MonitorRegistry(database).get(monitor.monitorId)?.contextRollTokens).toBeUndefined();
	} finally {
		database?.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("replacement cron triggers omit timezone but persist the effective IANA zone", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-update-timezone-"));
	let database: Store | undefined;
	try {
		database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const timezone = new Intl.DateTimeFormat().resolvedOptions().timeZone;
		const coverageCheckpoints = [{ source: at(1), from: at(0), to: at(1) }];
		const created = registry.add({
			name: "cron-zone",
			eventTypes: ["poll"],
			continuousCoverage: true,
			trigger: { kind: "cron", schedule: "* * * * *", coverageCheckpoints },
		});
		const updated = registry.update({
			monitorId: created.monitorId,
			trigger: { kind: "cron", schedule: "* * * * *", coverageCheckpoints },
		});
		expect(updated?.trigger).toEqual({
			kind: "cron",
			schedule: "* * * * *",
			timezone,
			coverageCheckpoints,
		});
		const row = database.monitors.rows().find((entry) => entry.monitor_id === created.monitorId);
		expect(JSON.parse(row?.trigger_json ?? "{}")).toEqual(updated?.trigger);
	} finally {
		database?.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("records rejected by checkpoint validation stay repairable", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-update-checkpoint-repair-"));
	let database: Store | undefined;
	try {
		const db = await Store.open(join(home, "gateway.db"));
		database = db;
		const registry = new MonitorRegistry(db);
		const monitorId = "invalid-checkpoint";
		db.transaction((tx) => {
			db.monitors.create(tx, {
				id: monitorId,
				name: "checkpoint-repair",
				triggerJson: JSON.stringify({
					kind: "cron",
					schedule: "0 9 * * *",
					timezone: "UTC",
					coverageCheckpoints: [{ source: at(0), from: at(0), to: at(1) }],
				}),
				eventTypesJson: JSON.stringify(["poll"]),
				burstPolicy: "coalesce",
				overlap: "queue",
				channelTargetJson: null,
				enabled: true,
				instruction: null,
				modelJson: null,
				serviceTier: null,
				procedureFilesJson: null,
			});
			db.core.metaSet(coverageEnabledKey(monitorId), "true");
		});
		expect(registry.get(monitorId)).toBeUndefined();
		const invalid = registry.invalid().find((entry) => entry.monitorId === monitorId);
		expect(invalid).toMatchObject({ loadable: true });
		expect(invalid?.reason).toContain("match a slot");
		const repaired = registry.update({
			monitorId,
			trigger: {
				kind: "cron",
				schedule: "0 9 * * *",
				timezone: "Asia/Seoul",
				coverageCheckpoints: [{ source: at(0), from: at(0), to: at(1) }],
			},
		});
		expect(repaired?.trigger).toMatchObject({ timezone: "Asia/Seoul" });
		expect(registry.get(monitorId)?.trigger).toMatchObject({ timezone: "Asia/Seoul" });
		expect(registry.invalid()).toEqual([]);
	} finally {
		database?.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("updating a webhook never replaces its generated route with a caller-chosen route", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-update-webhook-"));
	let database: Store | undefined;
	try {
		database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const original = registry.add({
			name: "webhook-update",
			trigger: { kind: "webhook", route: "caller-supplied" },
			eventTypes: ["webhook.changed"],
			enabled: false,
		});
		const before = registry.get(original.monitorId);
		if (before?.trigger.kind !== "webhook") throw new Error("expected persisted webhook trigger");
		expect(() => registry.update({ monitorId: original.monitorId, schedule: "0 */2 * * *" })).toThrow(
			"only cron monitors have a schedule",
		);
		expect(registry.get(original.monitorId)).toEqual(before);

		const updated = registry.update({
			monitorId: original.monitorId,
			trigger: { kind: "webhook", route: "replacement-route" },
		});
		if (updated?.trigger.kind !== "webhook") throw new Error("updated webhook was not persisted");

		expect(updated.trigger).toEqual({ kind: "webhook", route: before.trigger.route });
		expect(registry.list().map((entry) => entry.trigger)).toEqual([updated.trigger]);
	} finally {
		database?.close();
		await rm(home, { recursive: true, force: true });
	}
});
