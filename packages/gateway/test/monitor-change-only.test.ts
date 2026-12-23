import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type OriginRef, originKey } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { MONITOR_AUTHORING_HEADER } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { KO_CATALOG } from "../src/server/localization";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromResponder } from "./session-port.fake";

let directory = "";
let database: Store | undefined;
let server: GatewayServer | undefined;
let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;

afterEach(async () => {
	socket?.end();
	socket = undefined;
	await server?.stop();
	server = undefined;
	database?.close();
	database = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

const target: OriginRef = { platform: "slack", kind: "channel", conversationId: "change-only-test" };
type Fact = { factKey: string; revision: string; note: string };
const fact = (key: string, revision = "v1"): Fact => ({
	factKey: `repo/pr/${key}`,
	revision,
	note: `Pull request ${key} has outcome ${revision}.`,
});

async function waitFor<T>(read: () => T | undefined, label: string): Promise<T> {
	for (let attempt = 0; attempt < 400; attempt++) {
		const value = read();
		if (value !== undefined) return value;
		await Bun.sleep(5);
	}
	throw new Error(`timed out waiting for ${label}`);
}

async function setupTestGateway(
	existingMonitorId?: string,
	seed?: (db: Store, monitor: { readonly monitorId: string }) => void,
) {
	if (!existingMonitorId) directory = await mkdtemp(join(tmpdir(), "gajaeway-change-only-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
	};
	const db = await Store.open(config.dbPath);
	database = db;
	const sessionPort = sessionPortFromResponder({
		bind: (key, epoch) => `${key}-session-${epoch}`,
		respond: async (_sessionId, text) => {
			if (!text.startsWith(MONITOR_AUTHORING_HEADER)) return "[SILENT]";
			const match = text.match(/\[.*\]$/s);
			if (!match) throw new Error("monitor prompt has no event array");
			const events = JSON.parse(match[0]) as Array<{ eventId: string; payload: Fact }>;
			// Only author facts when dispatch actually requests them, not merely
			// because the input payload happens to contain both fields.
			const contract = text.slice(0, match.index);
			const requestsFacts = contract.includes("factKey") && contract.includes("revision");
			return JSON.stringify(
				events.map(({ eventId, payload }) =>
					requestsFacts ? { eventId, ...payload } : { eventId, note: payload.note },
				),
			);
		},
	});
	attachTestBrokerOwnership(db, sessionPort, config.gjc.agentDir);
	const registry = new MonitorRegistry(db);
	const monitor = existingMonitorId
		? registry.get(existingMonitorId)
		: registry.add({
				name: "change-only-watch",
				trigger: { kind: "cron", schedule: "0 0 1 1 *" },
				eventTypes: ["status.changed"],
				channelTarget: { origin: target },
				changeOnlyPolicy: true,
				burstPolicy: "coalesce",
			});
	if (!monitor) throw new Error(`missing persisted monitor ${existingMonitorId}`);
	seed?.(db, monitor);
	server = await startUnixServer({ config, database: db, sessionPort, onStop: () => db.close() });
	const frames: Array<Record<string, unknown>> = [];
	let buffered = "";
	const connected = await Bun.connect({
		unix: config.socketPath,
		socket: {
			data(_socket, data) {
				buffered += Buffer.from(data).toString("utf8");
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) if (line) frames.push(JSON.parse(line));
			},
		},
	});
	socket = connected;
	connected.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
	await waitFor(() => frames.find((frame) => frame.type === "negotiated"), "negotiation");
	const request = (verb: string, params: unknown) => ({
		v: "0.1",
		type: "request",
		id: crypto.randomUUID(),
		verb,
		params,
	});
	const reply = (id: string) => waitFor(() => frames.find((entry) => entry.id === id), `response ${id}`);
	const response = async (id: string) => {
		const frame = await reply(id);
		expect(frame.type).toBe("response");
		return frame.result as Record<string, unknown>;
	};
	const call = async (verb: string, params: unknown) => {
		const frame = request(verb, params);
		connected.write(`${JSON.stringify(frame)}\n`);
		return response(frame.id);
	};
	const deliveries = () =>
		db.outbox.rows().filter((row) => JSON.parse(row.payload_json).origin?.conversationId === target.conversationId);
	const submit = async (...facts: Fact[]) => {
		// One write admits the whole burst before the existing 250ms coalesce window closes.
		const requests = facts.map((payload) => request("monitor.test", { monitorId: monitor.monitorId, payload }));
		connected.write(requests.map((frame) => `${JSON.stringify(frame)}\n`).join(""));
		const eventIds = await Promise.all(requests.map(async ({ id }) => (await response(id)).eventId as string));
		await waitFor(
			() =>
				eventIds.every((id) => {
					const stage = db.monitors.eventGet(id)?.stage;
					return (
						stage === "authored" ||
						stage === "authored_no_delivery" ||
						stage === "contract_unmet" ||
						stage === "failed" ||
						stage === "failed_no_retry"
					);
				})
					? true
					: undefined,
			"authoring settlement",
		);
		return eventIds;
	};
	const confirm = async (deliveryId: string) => {
		expect(await call("delivery.confirm", { deliveryId })).toEqual({ settled: true });
	};
	const invalid = async (verb: string, params: unknown) => {
		const frame = request(verb, params);
		connected.write(`${JSON.stringify(frame)}\n`);
		expect(await reply(frame.id)).toMatchObject({
			type: "error",
			error: { code: "invalid_params", message: "monitor changeOnlyPolicy must be a boolean" },
		});
	};
	return { db, monitor, config, call, invalid, submit, deliveries, confirm };
}

test("monitor.add and monitor.update reject non-boolean policies without changing stored monitors", async () => {
	const ctx = await setupTestGateway();
	const registry = new MonitorRegistry(ctx.db);
	const before = registry.list();
	await ctx.invalid("monitor.add", {
		name: "invalid-policy",
		trigger: { kind: "webhook", route: "" },
		eventTypes: ["status.changed"],
		changeOnlyPolicy: "false",
	});
	await ctx.invalid("monitor.update", { monitorId: ctx.monitor.monitorId, changeOnlyPolicy: null });
	expect(registry.list()).toEqual(before);
});

test("authored key/revision delivers once while both poll observations remain recorded", async () => {
	const ctx = await setupTestGateway();
	const [first] = await ctx.submit(fact("42"));
	expect(ctx.deliveries()).toHaveLength(1);
	expect(JSON.parse(ctx.deliveries()[0]!.payload_json).text).toBe(fact("42").note);
	await ctx.confirm(ctx.deliveries()[0]!.delivery_id);
	const repeat = { ...fact("42"), note: "The same pull request remains merged, with more explanation." };
	const [second] = await ctx.submit(repeat);
	expect(ctx.deliveries()).toHaveLength(1);
	expect(ctx.db.monitors.eventGet(first!)?.stage).toBe("delivered");
	expect(ctx.db.monitors.eventGet(second!)?.stage).toBe("authored_no_delivery");
	expect(ctx.db.monitors.authoredOutput(first!)).toBe(fact("42").note);
	expect(ctx.db.monitors.authoredOutput(second!)).toBe(repeat.note);
	expect(ctx.db.monitors.eventRows().filter((row) => row.monitor_id === ctx.monitor.monitorId)).toHaveLength(2);
});

test("changed revision and regression after resolution are each reportable", async () => {
	const ctx = await setupTestGateway();
	for (const [index, revision] of ["v1", "v2", "v1"].entries()) {
		const [eventId] = await ctx.submit(fact("42", revision));
		expect(ctx.deliveries()).toHaveLength(index + 1);
		const delivery = ctx.deliveries().find((row) => row.state !== "confirmed")!;
		expect(JSON.parse(delivery.payload_json).text).toBe(fact("42", revision).note);
		await ctx.confirm(delivery.delivery_id);
		expect(ctx.db.monitors.eventGet(eventId!)?.stage).toBe("delivered");
	}
});

test("an unconfirmed terminal failure does not suppress the next report", async () => {
	const ctx = await setupTestGateway();
	const [failed] = await ctx.submit(fact("42"));
	const deliveryId = ctx.deliveries()[0]!.delivery_id;
	for (let attempt = 0; attempt < 5; attempt++) {
		expect(await ctx.call("delivery.fail", { deliveryId, reason: "adapter unavailable", ambiguous: false })).toEqual({
			recorded: true,
		});
	}
	expect(ctx.deliveries()[0]!.state).toBe("expired");
	expect(ctx.db.monitors.eventGet(failed!)?.stage).toBe("failed_no_retry");
	// A stale confirmation must not turn an expired report into confirmed fact state.
	await ctx.confirm(deliveryId);
	const [retry] = await ctx.submit(fact("42"));
	expect(ctx.deliveries()).toHaveLength(2);
	const replacement = ctx.deliveries().find((row) => row.delivery_id !== deliveryId)!;
	expect(JSON.parse(replacement.payload_json).text).toBe(fact("42").note);
	await ctx.confirm(replacement.delivery_id);
	expect(ctx.db.monitors.eventGet(retry!)?.stage).toBe("delivered");
});

test("confirmation tracks both facts in a coalesced delivery", async () => {
	const ctx = await setupTestGateway();
	await ctx.submit(fact("A"), fact("B"));
	expect(ctx.deliveries()).toHaveLength(1);
	expect(JSON.parse(ctx.deliveries()[0]!.payload_json).text.split("\n").sort()).toEqual([
		fact("A").note,
		fact("B").note,
	]);
	await ctx.confirm(ctx.deliveries()[0]!.delivery_id);
	const repeats = await ctx.submit(fact("A"), fact("B"));
	expect(ctx.deliveries()).toHaveLength(1);
	for (const id of repeats) expect(ctx.db.monitors.eventGet(id)?.stage).toBe("authored_no_delivery");
});

test("overlapping pending batches A+B then B+C admit only C in the second delivery", async () => {
	const ctx = await setupTestGateway();
	await ctx.submit(fact("A"), fact("B"));
	expect(ctx.deliveries()).toHaveLength(1);
	const first = ctx.deliveries()[0]!;
	expect(first.state).not.toBe("confirmed");
	const [duplicateB, newC] = await ctx.submit(fact("B"), fact("C"));
	expect(ctx.deliveries()).toHaveLength(2);
	const second = ctx.deliveries().find((row) => row.delivery_id !== first.delivery_id)!;
	expect(JSON.parse(second.payload_json).text).toBe(fact("C").note);
	expect(ctx.db.monitors.eventGet(duplicateB!)?.stage).toBe("authored_no_delivery");
	await ctx.confirm(second.delivery_id);
	expect(ctx.db.monitors.eventGet(newC!)?.stage).toBe("delivered");
	await ctx.confirm(first.delivery_id);
	const repeats = await ctx.submit(fact("A"), fact("B"), fact("C"));
	expect(ctx.deliveries()).toHaveLength(2);
	for (const id of repeats) expect(ctx.db.monitors.eventGet(id)?.stage).toBe("authored_no_delivery");
});

test("restarted gateway suppresses every confirmed fact but delivers changed revisions", async () => {
	const ctx = await setupTestGateway();
	const registry = new MonitorRegistry(ctx.db);
	expect(registry.get(ctx.monitor.monitorId)?.changeOnlyPolicy).toBe(true);
	expect(registry.update({ monitorId: ctx.monitor.monitorId, name: "renamed-watch" })?.changeOnlyPolicy).toBe(true);
	await ctx.submit(fact("A"), fact("B"));
	await ctx.confirm(ctx.deliveries()[0]!.delivery_id);
	socket?.end();
	socket = undefined;
	await server!.stop();
	server = undefined;
	database = undefined;
	const restarted = await setupTestGateway(ctx.monitor.monitorId);
	expect(restarted.monitor).toMatchObject({
		name: "renamed-watch",
		changeOnlyPolicy: true,
		channelTarget: { origin: target },
	});
	const repeats = await restarted.submit(
		{ ...fact("A"), note: "A still unchanged." },
		{ ...fact("B"), note: "B still unchanged." },
	);
	expect(restarted.deliveries()).toHaveLength(1);
	for (const id of repeats) expect(restarted.db.monitors.eventGet(id)?.stage).toBe("authored_no_delivery");
	await restarted.submit(fact("B", "v2"));
	expect(restarted.deliveries()).toHaveLength(2);
	const changed = restarted.deliveries().find((row) => row.state !== "confirmed");
	if (!changed) throw new Error("expected B v2 delivery");
	await restarted.confirm(changed.delivery_id);
	// A stale reservation for the second fact would also suppress the repeats
	// above, but would incorrectly block B from returning to v1 here.
	await restarted.submit(fact("A"), fact("B"));
	expect(restarted.deliveries()).toHaveLength(3);
	const regression = restarted.deliveries().find((row) => row.state !== "confirmed");
	if (!regression) throw new Error("expected B v1 regression delivery");
	expect(JSON.parse(regression.payload_json).text).toBe(fact("B").note);
});

test("change-only policy defaults off and persists explicit updates across restarts", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-change-only-policy-"));
	const dbPath = join(directory, "gateway.db");
	database = await Store.open(dbPath);
	let registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "policy-watch",
		trigger: { kind: "webhook", route: "" },
		eventTypes: ["status.changed"],
	});
	expect(monitor.changeOnlyPolicy).toBe(false);
	expect(registry.get(monitor.monitorId)?.changeOnlyPolicy).toBe(false);
	for (const policy of [true, false]) {
		expect(registry.update({ monitorId: monitor.monitorId, changeOnlyPolicy: policy })?.changeOnlyPolicy).toBe(policy);
		database.close();
		database = await Store.open(dbPath);
		registry = new MonitorRegistry(database);
		expect(registry.get(monitor.monitorId)?.changeOnlyPolicy).toBe(policy);
		expect(registry.list().find((record) => record.monitorId === monitor.monitorId)?.changeOnlyPolicy).toBe(policy);
		expect(database.monitors.row(monitor.monitorId)?.change_only_policy).toBe(policy ? 1 : 0);
	}
});

test("authored facts at both length limits are delivered and suppressed on repeat", async () => {
	const entry = { ...fact("42"), factKey: "k".repeat(1024), revision: "r".repeat(512) };
	const ctx = await setupTestGateway();
	await ctx.submit(entry);
	const [delivery] = ctx.deliveries();
	if (!delivery) throw new Error("expected a delivery at the length limits");
	expect(JSON.parse(delivery.payload_json).text).toBe(entry.note);
	await ctx.confirm(delivery.delivery_id);
	const [repeat] = await ctx.submit(entry);
	if (!repeat) throw new Error("expected a repeat observation");
	expect(ctx.db.monitors.eventGet(repeat)?.stage).toBe("authored_no_delivery");
	expect(ctx.deliveries()).toHaveLength(1);
});

for (const [label, invalid] of [
	["key with spaces", { factKey: "invalid key with spaces" }],
	["empty key", { factKey: "" }],
	["oversized key", { factKey: "k".repeat(1025) }],
	["revision with spaces", { revision: "invalid revision" }],
	["empty revision", { revision: "" }],
	["oversized revision", { revision: "r".repeat(513) }],
] as const) {
	test(`authored ${label} is rejected without admitting a delivery`, async () => {
		const ctx = await setupTestGateway();
		const [eventId] = await ctx.submit({ ...fact("42"), ...invalid });
		if (!eventId) throw new Error("expected an observation");
		expect(ctx.deliveries()).toHaveLength(0);
		// Off-contract metadata is a protocol-invalid response: held, never replayed.
		expect(ctx.db.monitors.eventGet(eventId)?.stage).toBe("failed_no_retry");
		expect(ctx.db.monitors.failure(eventId)).toBeDefined();
		expect(ctx.db.monitors.authoredOutput(eventId)).toBeUndefined();
		expect(ctx.db.monitors.authoredFact(eventId)).toBeUndefined();
	});
}

test("startup recovery reserves a persisted fact, then confirmation suppresses an identical fact", async () => {
	const entry = fact("42");
	let seededEventId = "";
	const ctx = await setupTestGateway(undefined, (db, monitor) => {
		seededEventId = crypto.randomUUID();
		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId: seededEventId,
				monitorId: monitor.monitorId,
				eventType: "status.changed",
				payloadJson: JSON.stringify(entry),
				firedAt: new Date().toISOString(),
			});
			expect(
				db.monitors.authorFenced(tx, seededEventId, "", entry.note, false, Date.now(), {
					factKey: entry.factKey,
					revision: entry.revision,
				}),
			).toBe(true);
		});
	});
	const recovered = await waitFor(() => ctx.deliveries()[0], "recovered delivery");
	expect(JSON.parse(recovered.payload_json).text).toBe(entry.note);
	expect(ctx.db.monitors.authoredFact(seededEventId)).toEqual({
		factKey: entry.factKey,
		revision: entry.revision,
	});
	await ctx.confirm(recovered.delivery_id);
	const [repeat] = await ctx.submit(entry);
	if (!repeat) throw new Error("expected a repeat observation");
	expect(ctx.db.monitors.eventGet(repeat)?.stage).toBe("authored_no_delivery");
	expect(ctx.deliveries()).toHaveLength(1);
});

test("a language-withheld change-only note does not consume its fact revision", async () => {
	const ctx = await setupTestGateway(undefined, (db) => {
		db.transaction((tx) =>
			db.inbox.enqueue(tx, {
				messageId: "ko-human",
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "한국어로 결과를 보고해 주세요.",
			}),
		);
	});
	const withheld = { ...fact("42"), note: "修正内容と判定結果の独立確認も始めました。" };
	const [withheldEventId] = await ctx.submit(withheld);
	expect(ctx.deliveries()).toHaveLength(1);
	const [notice] = ctx.deliveries();
	if (!notice) throw new Error("expected a notice delivery");
	expect(JSON.parse(notice.payload_json).text).toBe(KO_CATALOG["reply.withheld.language"]);
	await ctx.confirm(notice.delivery_id);
	expect(ctx.db.monitors.eventGet(withheldEventId!)?.stage).toBe("delivered");
	const safe = { ...fact("42"), note: "수정 내용과 판정 결과를 확인했습니다." };
	const [safeEventId] = await ctx.submit(safe);
	expect(ctx.deliveries()).toHaveLength(2);
	const success = ctx.deliveries().find((row) => row.delivery_id !== notice.delivery_id);
	if (!success) throw new Error("expected the same fact to deliver after a safe note");
	expect(JSON.parse(success.payload_json).text).toBe(safe.note);
	await ctx.confirm(success.delivery_id);
	expect(ctx.db.monitors.eventGet(safeEventId!)?.stage).toBe("delivered");
});

test("stored-output recovery withholds a violating fact without consuming its revision", async () => {
	const entry = fact("42");
	const note = "修正内容と判定結果の独立確認も始めました。";
	let seededEventId = "";
	const ctx = await setupTestGateway(undefined, (db, monitor) => {
		seededEventId = crypto.randomUUID();
		db.transaction((tx) => {
			db.inbox.enqueue(tx, {
				messageId: "ko-recovery-human",
				originKey: originKey(target),
				originRefJson: JSON.stringify(target),
				body: "한국어로 결과를 보고해 주세요.",
			});
			db.monitors.eventCreate(tx, {
				eventId: seededEventId,
				monitorId: monitor.monitorId,
				eventType: "status.changed",
				payloadJson: JSON.stringify({ ...entry, note }),
				firedAt: new Date().toISOString(),
			});
			expect(
				db.monitors.authorFenced(tx, seededEventId, "", note, false, Date.now(), {
					factKey: entry.factKey,
					revision: entry.revision,
				}),
			).toBe(true);
		});
	});
	const recovered = await waitFor(() => ctx.deliveries()[0], "recovered delivery");
	expect(JSON.parse(recovered.payload_json).text).toBe(KO_CATALOG["reply.withheld.language"]);
	expect(ctx.db.monitors.authoredFact(seededEventId)).toEqual({
		factKey: entry.factKey,
		revision: entry.revision,
	});
	await ctx.confirm(recovered.delivery_id);
	const safe = { ...fact("42"), note: "수정 내용과 판정 결과를 확인했습니다." };
	const [safeEventId] = await ctx.submit(safe);
	expect(ctx.deliveries()).toHaveLength(2);
	const success = ctx.deliveries().find((row) => row.delivery_id !== recovered.delivery_id);
	if (!success) throw new Error("expected the withheld fact revision to remain deliverable");
	expect(JSON.parse(success.payload_json).text).toBe(safe.note);
	await ctx.confirm(success.delivery_id);
	expect(ctx.db.monitors.eventGet(safeEventId!)?.stage).toBe("delivered");
});
