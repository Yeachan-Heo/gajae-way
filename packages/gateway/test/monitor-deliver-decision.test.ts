import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type ChatMessagePayload, type OriginRef, originKey } from "@gajae-gateway/protocol";
import { DeliveryService } from "../src/delivery/delivery";
import * as propagateModule from "../src/monitors/propagate";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { LATEST_SCHEMA_VERSION, Store } from "../src/store";
import { sessionPortFromScript } from "./session-port.fake";

const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "deliver-room" };

function eventsFromPrompt(text: string): Array<{ eventId: string; payload?: unknown }> {
	const match = text.match(/\[.*\]$/s);
	if (!match) throw new Error("prompt has no event array");
	return JSON.parse(match[0]) as Array<{ eventId: string; payload?: unknown }>;
}

const stage = (db: Store, id: string) => db.monitors.eventGet(id)?.stage;
const outboxTexts = (db: Store): string[] =>
	db.outbox.rows().map((row) => (JSON.parse(row.payload_json) as { text?: string }).text ?? "");

async function waitFor(condition: () => boolean, message: string, attempts = 1000): Promise<void> {
	for (let attempt = 0; attempt < attempts; attempt++) {
		if (condition()) return;
		await Bun.sleep(5);
	}
	throw new Error(message);
}

async function openPipeline(directory: string, respond: (prompt: string) => string | Promise<string>) {
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const delivered: ChatMessagePayload[] = [];
	const propagator = new MonitorPropagator({
		database,
		registry,
		sessionPort: sessionPortFromScript({
			bind: async () => ({ sessionId: "deliver-session" }),
			respond: async (_id, text) => respond(text),
		}),
		memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
		deliver: (payload) => delivered.push(payload),
	});
	return { database, registry, propagator, delivered };
}

test("deliver true sends the note and deliver false records the full note without sending", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-"));
	let pipeline: MonitorPropagator | undefined;
	let database: Store | undefined;
	try {
		const ctx = await openPipeline(directory, (prompt) =>
			JSON.stringify(
				eventsFromPrompt(prompt).map(({ eventId }) => ({
					eventId,
					note: "Release r-9 merged at abc123.",
					deliver: true,
				})),
			),
		);
		pipeline = ctx.propagator;
		database = ctx.database;
		const monitor = ctx.registry.add({
			name: "deliver-true",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deliver.tick"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const sentId = await pipeline.submitAwaitable(monitor.monitorId, "deliver.tick", { n: 1 });
		expect(stage(database, sentId)).toBe("authored");
		expect(database.monitors.authoredOutput(sentId)).toBe("Release r-9 merged at abc123.");
		expect(outboxTexts(database)).toEqual(["Release r-9 merged at abc123."]);
		expect(ctx.delivered.map((payload) => payload.text)).toEqual(["Release r-9 merged at abc123."]);

		ctx.database.close();
		database = undefined;
		const skippedDirectory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-skip-"));
		const ctx2 = await openPipeline(skippedDirectory, (prompt) =>
			JSON.stringify(
				eventsFromPrompt(prompt).map(({ eventId }) => ({
					eventId,
					note: "Checked every queue; nothing needs delivery.\n\n[SILENT] trailing note",
					deliver: false,
				})),
			),
		);
		pipeline = ctx2.propagator;
		database = ctx2.database;
		const monitor2 = ctx2.registry.add({
			name: "deliver-false",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deliver.tick"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const skippedId = await pipeline.submitAwaitable(monitor2.monitorId, "deliver.tick", { n: 2 });
		expect(stage(database, skippedId)).toBe("authored_no_delivery");
		expect(database.monitors.authoredOutput(skippedId)).toBe(
			"Checked every queue; nothing needs delivery.\n\n[SILENT] trailing note",
		);
		expect(outboxTexts(database)).toEqual([]);
		expect(ctx2.delivered).toEqual([]);
		ctx2.database.close();
		database = undefined;
		await rm(skippedDirectory, { recursive: true, force: true });
	} finally {
		await pipeline?.drain();
		pipeline?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a mixed batch delivers only deliver true entries and records deliver false entries in full", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-mixed-"));
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		const ctx = await openPipeline(directory, (prompt) =>
			JSON.stringify(
				eventsFromPrompt(prompt).map(({ eventId, payload }) => {
					const entry = payload as { note: string; deliver: boolean };
					return { eventId, note: entry.note, deliver: entry.deliver };
				}),
			),
		);
		database = ctx.database;
		pipeline = ctx.propagator;
		const monitor = ctx.registry.add({
			name: "deliver-mixed",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["mixed.tick"],
			burstPolicy: "coalesce",
			channelTarget: { origin: target },
		});
		const sendId = pipeline.submit(monitor.monitorId, "mixed.tick", {
			note: "Concrete finding: build failed.",
			deliver: true,
		});
		const skipId = pipeline.submit(monitor.monitorId, "mixed.tick", {
			note: "Checked second target; no change.",
			deliver: false,
		});
		await waitFor(
			() => stage(database!, sendId) === "authored" && stage(database!, skipId) === "authored_no_delivery",
			"mixed batch did not settle",
		);
		await pipeline.drain();
		expect(database.monitors.authoredOutput(sendId)).toBe("Concrete finding: build failed.");
		expect(database.monitors.authoredOutput(skipId)).toBe("Checked second target; no change.");
		expect(outboxTexts(database)).toEqual(["Concrete finding: build failed."]);
		expect(ctx.delivered.map((payload) => payload.text)).toEqual(["Concrete finding: build failed."]);
	} finally {
		await pipeline?.drain();
		pipeline?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("restart recovery uses the stored deliver decision for both values", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-restart-"));
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "deliver-restart",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["restart.tick"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const sentId = crypto.randomUUID();
		const skippedId = crypto.randomUUID();
		const now = Date.now();
		database.transaction((tx) => {
			for (const id of [sentId, skippedId]) {
				database!.monitors.eventCreate(tx, {
					eventId: id,
					monitorId: monitor.monitorId,
					eventType: "restart.tick",
					payloadJson: JSON.stringify({ id }),
					firedAt: new Date(now).toISOString(),
				});
				database!.monitors.eventUpdate(tx, id, "failed");
			}
			database!.monitors.authoredOutputCreate(tx, sentId, "Recovered finding.", true);
			database!.monitors.authoredOutputCreate(tx, skippedId, "Recovered no-delivery findings.", false);
		});
		const delivered: ChatMessagePayload[] = [];
		let prompts = 0;
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "deliver-session" }),
				respond: async (_id, text) => {
					prompts++;
					return JSON.stringify(
						eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "fresh", deliver: true })),
					);
				},
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
		});
		await pipeline.reconcile();
		await pipeline.drain();
		expect(prompts).toBe(0);
		expect(stage(database, sentId)).toBe("authored");
		expect(stage(database, skippedId)).toBe("authored_no_delivery");
		expect(database.monitors.authoredOutput(sentId)).toBe("Recovered finding.");
		expect(database.monitors.authoredOutput(skippedId)).toBe("Recovered no-delivery findings.");
		expect(outboxTexts(database)).toEqual(["Recovered finding."]);
		expect(delivered.map((payload) => payload.text)).toEqual(["Recovered finding."]);
	} finally {
		await pipeline?.drain();
		pipeline?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("migration 74 backfills legacy authored outputs once from their pre-decision note", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-legacy-"));
	const path = join(directory, "gateway.db");
	try {
		const fresh = await Store.open(path);
		const registry = new MonitorRegistry(fresh);
		const monitor = registry.add({
			name: "deliver-legacy",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["legacy.tick"],
			burstPolicy: "serialize",
		});
		const ids = {
			real: crypto.randomUUID(),
			silent: crypto.randomUUID(),
			embedded: crypto.randomUUID(),
			blank: crypto.randomUUID(),
		};
		fresh.transaction((tx) => {
			for (const [label, id] of Object.entries(ids)) {
				fresh.monitors.eventCreate(tx, {
					eventId: id,
					monitorId: monitor.monitorId,
					eventType: "legacy.tick",
					payloadJson: JSON.stringify({ label }),
					firedAt: new Date().toISOString(),
				});
			}
		});
		fresh.close();
		const raw = new Database(path);
		try {
			expect(LATEST_SCHEMA_VERSION).toBeGreaterThanOrEqual(74);
			raw.exec("ALTER TABLE authored_outputs DROP COLUMN deliver");
			raw.exec("DELETE FROM schema_migrations WHERE version = 74");
			const insert = raw.query("INSERT INTO authored_outputs (event_id, output_text, authored_at) VALUES (?, ?, ?)");
			const authoredAt = new Date().toISOString();
			insert.run(ids.real, "Legacy concrete finding.", authoredAt);
			insert.run(ids.silent, "[SILENT]", authoredAt);
			insert.run(ids.embedded, "Nothing new.\n\n[SILENT]", authoredAt);
			insert.run(ids.blank, "  \n ", authoredAt);
		} finally {
			raw.close();
		}
		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			const authoredDeliver = upgraded.monitors.authoredDeliver.bind(upgraded.monitors);
			expect(authoredDeliver(ids.real)).toBe(true);
			expect(authoredDeliver(ids.silent)).toBe(false);
			expect(authoredDeliver(ids.embedded)).toBe(false);
			expect(authoredDeliver(ids.blank)).toBe(false);
			expect(upgraded.monitors.authoredOutput(ids.real)).toBe("Legacy concrete finding.");
		} finally {
			upgraded.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test.each([
	["missing deliver", (eventId: string) => [{ eventId, note: "Concrete finding." }]],
	["non-boolean deliver (number)", (eventId: string) => [{ eventId, note: "Concrete finding.", deliver: 1 }]],
	["non-boolean deliver (string)", (eventId: string) => [{ eventId, note: "Concrete finding.", deliver: "true" }]],
	["deliver true with blank note", (eventId: string) => [{ eventId, note: "  \n ", deliver: true }]],
	["deliver true with a silence marker", (eventId: string) => [{ eventId, note: "[SILENT]", deliver: true }]],
	[
		"deliver true with a closing silence marker",
		(eventId: string) => [{ eventId, note: "Checked everything.\n\n[SILENT]", deliver: true }],
	],
])("rejects invalid authoring answer: %s without delivery or persistence", async (_label, makeEntry) => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-invalid-"));
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		const ctx = await openPipeline(directory, (prompt) =>
			JSON.stringify(eventsFromPrompt(prompt).map(({ eventId }) => makeEntry(eventId)[0])),
		);
		database = ctx.database;
		pipeline = ctx.propagator;
		const monitor = ctx.registry.add({
			name: "deliver-invalid",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["invalid.tick"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const eventId = await pipeline.submitAwaitable(monitor.monitorId, "invalid.tick", { n: 1 });
		expect(stage(database, eventId)).toBe("failed_no_retry");
		expect(database.monitors.authoredOutput(eventId)).toBeUndefined();
		expect(database.monitors.failure(eventId)?.code).toStartWith("authoring_response_invalid");
		expect(database.monitors.failure(eventId)?.protocol_reason).toBeDefined();
		expect(ctx.database.outbox.rows()).toEqual([]);
		expect(ctx.delivered).toEqual([]);
	} finally {
		await pipeline?.drain();
		pipeline?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("the worst-case authoring response at MAX_BURST_EVENTS_PER_TURN fits the 16 KiB protocol ceiling", () => {
	const cap = (propagateModule as { MAX_BURST_EVENTS_PER_TURN?: number }).MAX_BURST_EVENTS_PER_TURN;
	expect(cap).toBeGreaterThan(0);
	const uuid = "00000000-0000-0000-0000-000000000000";
	// Worst compact entry: full UUID, an 8-byte note (same as the previous
	// "[SILENT]" budget), and the longer boolean spelling "false".
	const responseFor = (count: number) =>
		JSON.stringify(Array.from({ length: count }, () => ({ eventId: uuid, note: "recorded", deliver: false })));
	expect(Buffer.byteLength(responseFor(cap!), "utf8")).toBeLessThanOrEqual(16 * 1024);
	// The old 200-event limit no longer fits once the required boolean is present.
	expect(Buffer.byteLength(responseFor(200), "utf8")).toBeGreaterThan(16 * 1024);
	// At least two bytes per entry remain for separators/pretty formatting.
	expect(16 * 1024 - Buffer.byteLength(responseFor(cap!), "utf8")).toBeGreaterThanOrEqual(cap! * 2);
});
