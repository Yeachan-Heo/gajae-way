import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ChatMessagePayload, OriginRef } from "@gajae-gateway/protocol";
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
					note: "Checked every queue; nothing needs delivery.",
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
		expect(database.monitors.authoredOutput(skippedId)).toBe("Checked every queue; nothing needs delivery.");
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

test("ordinary factual notes beginning with Silent or No reply remain deliverable", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-ordinary-prefix-"));
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		const ctx = await openPipeline(directory, (prompt) =>
			JSON.stringify(
				eventsFromPrompt(prompt).map(({ eventId, payload }) => ({
					eventId,
					note: (payload as { note: string }).note,
					deliver: true,
				})),
			),
		);
		database = ctx.database;
		pipeline = ctx.propagator;
		const monitor = ctx.registry.add({
			name: "deliver-ordinary-prefix",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["ordinary.prefix"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const silentNote = "Silent install completed; tests green.";
		const noReplyNote = "No reply from upstream after 10 minutes; retrying.";
		const trailingProseNote = "All checks passed; upstream stayed silent";
		const awaitingNote = "Awaiting upstream; no reply";
		const firstId = await pipeline.submitAwaitable(monitor.monitorId, "ordinary.prefix", { note: silentNote });
		const secondId = await pipeline.submitAwaitable(monitor.monitorId, "ordinary.prefix", { note: noReplyNote });
		const thirdId = await pipeline.submitAwaitable(monitor.monitorId, "ordinary.prefix", {
			note: trailingProseNote,
		});
		const fourthId = await pipeline.submitAwaitable(monitor.monitorId, "ordinary.prefix", { note: awaitingNote });
		expect(stage(database, firstId)).toBe("authored");
		expect(stage(database, secondId)).toBe("authored");
		expect(stage(database, thirdId)).toBe("authored");
		expect(stage(database, fourthId)).toBe("authored");
		expect(database.monitors.authoredOutput(firstId)).toBe(silentNote);
		expect(database.monitors.authoredOutput(secondId)).toBe(noReplyNote);
		expect(database.monitors.authoredOutput(thirdId)).toBe(trailingProseNote);
		expect(database.monitors.authoredOutput(fourthId)).toBe(awaitingNote);
		expect(outboxTexts(database)).toEqual([silentNote, noReplyNote, trailingProseNote, awaitingNote]);
		expect(ctx.delivered.map((payload) => payload.text)).toEqual([
			silentNote,
			noReplyNote,
			trailingProseNote,
			awaitingNote,
		]);
	} finally {
		await pipeline?.drain();
		pipeline?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a fresh authoring dispatch versions its saved pointer for strict recovery", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-versioned-"));
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		let observed: string | undefined;
		const ctx = await openPipeline(directory, (prompt) => {
			const events = eventsFromPrompt(prompt);
			const first = events[0];
			if (first) observed = database!.core.metaGet(`monitor_authoring_turn:${first.eventId}`);
			return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "Fresh finding.", deliver: true })));
		});
		database = ctx.database;
		pipeline = ctx.propagator;
		const monitor = ctx.registry.add({
			name: "deliver-versioned",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["versioned.tick"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const eventId = await pipeline.submitAwaitable(monitor.monitorId, "versioned.tick", { n: 1 });
		expect(JSON.parse(observed ?? "{}")).toMatchObject({ explicitDeliver: true, eventIds: [eventId] });
		expect(stage(database, eventId)).toBe("authored");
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

test("one invalid entry fails only that event while valid siblings persist and deliver once", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-partial-"));
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	let firstPrompts = 0;
	try {
		const ctx = await openPipeline(directory, (prompt) => {
			firstPrompts += 1;
			const events = eventsFromPrompt(prompt);
			expect(events).toHaveLength(4);
			return JSON.stringify(
				events.map(({ eventId, payload }) => {
					switch ((payload as { kind: string }).kind) {
						case "contradiction":
							return { eventId, note: "[SILENT]", deliver: true };
						case "missing":
							return { eventId, note: "Build alert with omitted decision." };
						case "alert":
							return { eventId, note: "Real alert: deploy failed.", deliver: true };
						default:
							return { eventId, note: "Checked queue; nothing to send.", deliver: false };
					}
				}),
			);
		});
		database = ctx.database;
		pipeline = ctx.propagator;
		const monitor = ctx.registry.add({
			name: "deliver-partial-invalid",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["partial.tick"],
			burstPolicy: "coalesce",
			channelTarget: { origin: target },
		});
		const ids = {
			contradiction: pipeline.submit(monitor.monitorId, "partial.tick", { kind: "contradiction" }),
			missing: pipeline.submit(monitor.monitorId, "partial.tick", { kind: "missing" }),
			alert: pipeline.submit(monitor.monitorId, "partial.tick", { kind: "alert" }),
			skip: pipeline.submit(monitor.monitorId, "partial.tick", { kind: "skip" }),
		};
		await waitFor(
			() =>
				stage(database!, ids.contradiction) === "failed_no_retry" &&
				stage(database!, ids.missing) === "failed_no_retry" &&
				stage(database!, ids.alert) === "authored" &&
				stage(database!, ids.skip) === "authored_no_delivery",
			"mixed invalid batch did not settle",
		);
		await pipeline.drain();
		expect(firstPrompts).toBe(1);
		expect(database.monitors.authoredOutput(ids.contradiction)).toBeUndefined();
		expect(database.monitors.authoredOutput(ids.missing)).toBeUndefined();
		expect(database.monitors.authoredOutput(ids.alert)).toBe("Real alert: deploy failed.");
		expect(database.monitors.authoredOutput(ids.skip)).toBe("Checked queue; nothing to send.");
		expect(database.monitors.failure(ids.contradiction)?.code).toStartWith("authoring_response_invalid");
		expect(database.monitors.failure(ids.contradiction)?.protocol_reason).toBe("protocol_off_contract");
		expect(database.monitors.failure(ids.missing)?.code).toStartWith("authoring_response_invalid");
		expect(database.monitors.failure(ids.missing)?.protocol_reason).toBe("protocol_entry_missing_field");
		expect(database.monitors.eventSettlement(ids.contradiction)).toBeDefined();
		expect(database.monitors.eventSettlement(ids.missing)).toBeDefined();
		expect(database.memory.get(`monitor-event-intent:${ids.contradiction}`)).toBeUndefined();
		expect(database.memory.get(`monitor-event-intent:${ids.missing}`)).toBeUndefined();
		expect(database.memory.get(`monitor-event-intent:${ids.alert}`)).toBeDefined();
		expect(database.memory.get(`monitor-event-intent:${ids.skip}`)).toBeDefined();
		const batchIds = Object.values(ids).map((id) => database!.monitors.eventGet(id)?.batch_id);
		expect(batchIds[0]).toBeTruthy();
		expect(new Set(batchIds).size).toBe(1);
		expect(outboxTexts(database)).toEqual(["Real alert: deploy failed."]);
		expect(ctx.delivered.map((payload) => payload.text)).toEqual(["Real alert: deploy failed."]);

		await pipeline.drain();
		pipeline.dispose();
		database.close();
		pipeline = undefined;
		database = undefined;
		const restarted = await openPipeline(directory, () => {
			throw new Error("restart must not re-author a settled response");
		});
		pipeline = restarted.propagator;
		database = restarted.database;
		await pipeline.reconcile();
		await pipeline.drain();
		expect(restarted.delivered).toEqual([]);
		expect(outboxTexts(database)).toEqual(["Real alert: deploy failed."]);
		expect(stage(database, ids.contradiction)).toBe("failed_no_retry");
		expect(stage(database, ids.missing)).toBe("failed_no_retry");
		expect(stage(database, ids.alert)).toBe("authored");
		expect(stage(database, ids.skip)).toBe("authored_no_delivery");
		expect(database.monitors.authoredOutput(ids.contradiction)).toBeUndefined();
		expect(database.monitors.authoredOutput(ids.missing)).toBeUndefined();
		expect(database.monitors.authoredOutput(ids.alert)).toBe("Real alert: deploy failed.");
		expect(database.monitors.authoredOutput(ids.skip)).toBe("Checked queue; nothing to send.");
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

test("recovery reclassifies persisted leading-silent monitor output before delivery", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-silent-recovery-"));
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "deliver-silent-recovery",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["silent.tick"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const eventId = crypto.randomUUID();
		database.transaction((tx) => {
			database!.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "silent.tick",
				payloadJson: JSON.stringify({ id: eventId }),
				firedAt: new Date().toISOString(),
			});
			database!.monitors.eventUpdate(tx, eventId, "failed");
			database!.monitors.authoredOutputCreate(tx, eventId, "[SILENT] sensitive prose", true);
		});
		const delivered: ChatMessagePayload[] = [];
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "deliver-session" }),
				respond: async () => {
					throw new Error("recovery must not re-author persisted output");
				},
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
		});
		await pipeline.reconcile();
		await pipeline.drain();
		expect(stage(database, eventId)).toBe("authored_no_delivery");
		expect(database.monitors.authoredOutput(eventId)).toBe("[SILENT] sensitive prose");
		expect(outboxTexts(database)).toEqual([]);
		expect(delivered).toEqual([]);
		const intent = database.memory.get(`monitor-event-intent:${eventId}`);
		expect(JSON.parse(intent!.payload_json)).toMatchObject({ deliver: false });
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
			raw.exec("DELETE FROM schema_migrations WHERE version >= 74");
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

test("migration 74 skips quarantined authored outputs without updating protected rows", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-quarantine-"));
	const path = join(directory, "gateway.db");
	try {
		const fresh = await Store.open(path);
		const registry = new MonitorRegistry(fresh);
		const monitor = registry.add({
			name: "deliver-quarantine",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["legacy.quarantined"],
			burstPolicy: "serialize",
		});
		const ids = {
			active: crypto.randomUUID(),
			quarantined: crypto.randomUUID(),
		};
		fresh.transaction((tx) => {
			fresh.monitors.eventCreate(tx, {
				eventId: ids.quarantined,
				monitorId: monitor.monitorId,
				eventType: "legacy.quarantined",
				payloadJson: JSON.stringify({ id: ids.quarantined }),
				firedAt: new Date().toISOString(),
			});
		});
		fresh.transaction((tx) =>
			fresh.bindings.cutoverBrokerAuthority(tx, {
				expectedAuthority: null,
				targetAuthority: { canonicalAgentDir: "/tmp/gajaeway-quarantine-target", identity: "legacy-cutover" },
				evidence: "Test operator authorized historical monitor quarantine",
				disposition: "quarantine",
			}),
		);
		fresh.transaction((tx) => {
			fresh.monitors.eventCreate(tx, {
				eventId: ids.active,
				monitorId: monitor.monitorId,
				eventType: "legacy.quarantined",
				payloadJson: JSON.stringify({ id: ids.active }),
				firedAt: new Date().toISOString(),
			});
		});
		fresh.close();
		const raw = new Database(path);
		try {
			raw.exec("ALTER TABLE authored_outputs DROP COLUMN deliver");
			raw.exec("DELETE FROM schema_migrations WHERE version >= 74");
			const insert = raw.query("INSERT INTO authored_outputs (event_id, output_text, authored_at) VALUES (?, ?, ?)");
			const authoredAt = new Date().toISOString();
			insert.run(ids.active, "Active legacy finding.", authoredAt);
			insert.run(ids.quarantined, "Quarantined legacy finding.", authoredAt);
		} finally {
			raw.close();
		}
		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(upgraded.schemaVersion).toBeGreaterThanOrEqual(74);
			expect(upgraded.monitors.authoredDeliver(ids.active)).toBe(true);
			expect(upgraded.monitors.authoredOutput(ids.quarantined)).toBe("Quarantined legacy finding.");
			expect(upgraded.monitors.authoredDeliver(ids.quarantined)).toBe(false);
		} finally {
			upgraded.close();
		}
		const inspected = new Database(path, { readonly: true });
		try {
			expect(inspected.query("SELECT deliver FROM authored_outputs WHERE event_id = ?").get(ids.active)).toEqual({
				deliver: 1,
			});
			expect(inspected.query("SELECT deliver FROM authored_outputs WHERE event_id = ?").get(ids.quarantined)).toEqual({
				deliver: null,
			});
		} finally {
			inspected.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("upgrade recovery applies the base note rule to a completed pre-74 saved operation", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-legacy-op-"));
	const path = join(directory, "gateway.db");
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		const fresh = await Store.open(path);
		const registry = new MonitorRegistry(fresh);
		const monitor = registry.add({
			name: "legacy-operation",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["legacy.operation"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const ids = {
			send: crypto.randomUUID(),
			silent: crypto.randomUUID(),
			override: crypto.randomUUID(),
			silentOverride: crypto.randomUUID(),
			longSilent: crypto.randomUUID(),
		};
		const longSilentNote = `Legacy long finding. `.repeat(30) + "[SILENT]";
		const sessionId = "legacy-operation-session";
		const opRef = "gw-m-legacy-operation";
		fresh.transaction((tx) => {
			for (const id of Object.values(ids)) {
				fresh.monitors.eventCreate(tx, {
					eventId: id,
					monitorId: monitor.monitorId,
					eventType: "legacy.operation",
					payloadJson: JSON.stringify({ id }),
					firedAt: new Date().toISOString(),
				});
				fresh.monitors.eventUpdate(tx, id, "dispatched", "legacy-operation-batch");
			}
		});
		// Schema 73 wrote this pointer before the explicit deliver decision existed.
		const pointer = JSON.stringify({
			sessionId,
			opRef,
			eventIds: [ids.send, ids.silent, ids.override, ids.silentOverride, ids.longSilent],
		});
		for (const id of Object.values(ids)) fresh.core.metaSet(`monitor_authoring_turn:${id}`, pointer);
		fresh.close();
		const raw = new Database(path);
		try {
			raw.exec("ALTER TABLE authored_outputs DROP COLUMN deliver");
			raw.exec("DELETE FROM schema_migrations WHERE version >= 74");
		} finally {
			raw.close();
		}
		database = await Store.open(path);
		expect(database.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(database.schemaVersion).toBeGreaterThanOrEqual(74);
		for (const id of Object.values(ids)) {
			expect(database.core.metaGet(`monitor_authoring_turn:${id}`)).toBe(pointer);
			expect(JSON.parse(pointer)).not.toHaveProperty("explicitDeliver");
		}
		const reopenedRegistry = new MonitorRegistry(database);
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId }),
			respond: async () => {
				throw new Error("upgrade recovery must harvest its completed operation, never re-request");
			},
		});
		sessionPort.seedOperation(
			opRef,
			sessionId,
			"terminal_ok",
			JSON.stringify([
				{ eventId: ids.send, note: "Legacy upgrade finding." },
				{ eventId: ids.silent, note: "[SILENT]" },
				{
					eventId: ids.override,
					note: "Legacy unexpected deliver field finding.",
					deliver: false,
				},
				{ eventId: ids.silentOverride, note: "[SILENT]", deliver: true },
				{ eventId: ids.longSilent, note: longSilentNote },
			]),
		);
		const delivered: ChatMessagePayload[] = [];
		pipeline = new MonitorPropagator({
			database,
			registry: reopenedRegistry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
		});
		await pipeline.reconcile();
		await pipeline.drain();
		expect(sessionPort.sendAttempts).toHaveLength(0);
		expect(stage(database, ids.send)).toBe("authored");
		expect(stage(database, ids.silent)).toBe("authored_no_delivery");
		expect(stage(database, ids.override)).toBe("authored");
		expect(stage(database, ids.silentOverride)).toBe("authored_no_delivery");
		expect(stage(database, ids.longSilent)).toBe("authored_no_delivery");
		expect(Buffer.byteLength(longSilentNote, "utf8")).toBeGreaterThan(384);
		expect(database.monitors.authoredOutput(ids.send)).toBe("Legacy upgrade finding.");
		expect(database.monitors.authoredOutput(ids.silent)).toBe("[SILENT]");
		expect(database.monitors.authoredOutput(ids.override)).toBe("Legacy unexpected deliver field finding.");
		expect(database.monitors.authoredOutput(ids.silentOverride)).toBe("[SILENT]");
		expect(database.monitors.authoredOutput(ids.longSilent)).toBe(longSilentNote);
		expect(database.monitors.authoredDeliver(ids.send)).toBe(true);
		expect(database.monitors.authoredDeliver(ids.silent)).toBe(false);
		expect(database.monitors.authoredDeliver(ids.override)).toBe(true);
		expect(database.monitors.authoredDeliver(ids.silentOverride)).toBe(false);
		expect(database.monitors.authoredDeliver(ids.longSilent)).toBe(false);
		expect(outboxTexts(database)).toEqual(["Legacy upgrade finding.\nLegacy unexpected deliver field finding."]);
		expect(delivered.map((payload) => payload.text)).toEqual([
			"Legacy upgrade finding.\nLegacy unexpected deliver field finding.",
		]);
	} finally {
		await pipeline?.drain();
		pipeline?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a stored legacy [SILENT] monitor instruction prompts a factual no-delivery answer under explicit deliver", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-legacy-instruction-"));
	let pipeline: MonitorPropagator | undefined;
	let database: Store | undefined;
	try {
		let observedPrompt = "";
		const ctx = await openPipeline(directory, (prompt) => {
			observedPrompt = prompt;
			const match = prompt.match(/entry per event: (\[.*\])$/s);
			if (!match) throw new Error("prompt has no event array");
			const events = JSON.parse(match[1]!) as Array<{ eventId: string }>;
			return JSON.stringify(
				events.map(({ eventId }) => ({
					eventId,
					note: "Checked repository state; everything is clean.",
					deliver: false,
				})),
			);
		});
		pipeline = ctx.propagator;
		database = ctx.database;
		const monitor = ctx.registry.add({
			name: "legacy-silent-instruction",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["legacy.instruction"],
			burstPolicy: "serialize",
			instruction: "When everything is clean, stay silent: reply exactly `[SILENT]`.",
			channelTarget: { origin: target },
		});
		const eventId = await pipeline.submitAwaitable(monitor.monitorId, "legacy.instruction", {});
		expect(observedPrompt).toContain("reply exactly `[SILENT]`");
		expect(observedPrompt).toContain("This deliver rule overrides any monitor instruction");
		expect(stage(database, eventId)).toBe("authored_no_delivery");
		expect(database.monitors.authoredOutput(eventId)).toBe("Checked repository state; everything is clean.");
		expect(outboxTexts(database)).toEqual([]);
		expect(ctx.delivered).toEqual([]);
	} finally {
		await pipeline?.drain();
		pipeline?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a post-74 saved operation still requires an explicit deliver decision", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-new-op-"));
	const path = join(directory, "gateway.db");
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		database = await Store.open(path);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "new-operation",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["new.operation"],
			burstPolicy: "serialize",
		});
		const eventId = crypto.randomUUID();
		const sessionId = "new-operation-session";
		const opRef = "gw-m-new-operation";
		database.transaction((tx) => {
			database!.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "new.operation",
				payloadJson: JSON.stringify({ eventId }),
				firedAt: new Date().toISOString(),
			});
			database!.monitors.eventUpdate(tx, eventId, "dispatched", "new-operation-batch");
		});
		database.core.metaSet(
			`monitor_authoring_turn:${eventId}`,
			JSON.stringify({ sessionId, opRef, eventIds: [eventId], explicitDeliver: true }),
		);
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId }),
			respond: async () => {
				throw new Error("completed saved operation must be harvested");
			},
		});
		sessionPort.seedOperation(
			opRef,
			sessionId,
			"terminal_ok",
			JSON.stringify([{ eventId, note: "Legacy-shaped answer without deliver." }]),
		);
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		await pipeline.reconcile();
		await pipeline.drain();
		expect(sessionPort.sendAttempts).toHaveLength(0);
		expect(stage(database, eventId)).toBe("failed_no_retry");
		expect(database.monitors.authoredOutput(eventId)).toBeUndefined();
		expect(database.monitors.failure(eventId)?.code).toStartWith("authoring_response_invalid");
		expect(database.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
	} finally {
		await pipeline?.drain();
		pipeline?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("upgrade from schema 73 settles swept legacy silent intents at reconcile without rewriting payloads", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-upgrade73-"));
	const path = join(directory, "gateway.db");
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		const fresh = await Store.open(path);
		const registry = new MonitorRegistry(fresh);
		const monitor = registry.add({
			name: "legacy-intent-upgrade",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["legacy.intent"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const ids = {
			structuredSilent: crypto.randomUUID(),
			bareSilent: crypto.randomUUID(),
			nonSilent: crypto.randomUUID(),
			unparseable: crypto.randomUUID(),
		};
		const oldPayloads = {
			structuredSilent: JSON.stringify({
				kind: "monitor-event",
				identity: `monitor-event:${ids.structuredSilent}`,
				originRefJson: JSON.stringify(target),
				userText: `Monitor event ${ids.structuredSilent}: legacy.intent`,
				replyText: "[SILENT]",
			}),
			bareSilent: JSON.stringify("[SILENT]"),
			nonSilent: JSON.stringify({
				kind: "monitor-event",
				identity: `monitor-event:${ids.nonSilent}`,
				originRefJson: JSON.stringify(target),
				userText: `Monitor event ${ids.nonSilent}: legacy.intent`,
				replyText: "Legacy concrete finding.",
			}),
			unparseable: "not json",
		};
		const now = new Date().toISOString();
		fresh.transaction((tx) => {
			for (const id of Object.values(ids)) {
				fresh.monitors.eventCreate(tx, {
					eventId: id,
					monitorId: monitor.monitorId,
					eventType: "legacy.intent",
					payloadJson: JSON.stringify({ id }),
					firedAt: now,
				});
				fresh.monitors.eventUpdate(tx, id, "authored");
			}
			for (const [label, id] of Object.entries(ids)) {
				fresh.memory.createIntent(tx, {
					id: `monitor-event-intent:${id}`,
					kind: "monitor-event",
					payloadJson: oldPayloads[label as keyof typeof oldPayloads],
				});
			}
		});
		fresh.close();
		const raw = new Database(path);
		try {
			raw.exec("ALTER TABLE authored_outputs DROP COLUMN deliver");
			raw.exec("DELETE FROM schema_migrations WHERE version >= 74");
		} finally {
			raw.close();
		}
		database = await Store.open(path);
		expect(database.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(database.schemaVersion).toBeGreaterThanOrEqual(74);
		const reopenedRegistry = new MonitorRegistry(database);
		let prompts = 0;
		pipeline = new MonitorPropagator({
			database,
			registry: reopenedRegistry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "deliver-session" }),
				respond: async () => {
					prompts += 1;
					return "[]";
				},
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		await pipeline.reconcile();
		await pipeline.drain();
		expect(prompts).toBe(0);
		expect(stage(database, ids.structuredSilent)).toBe("authored_no_delivery");
		expect(stage(database, ids.bareSilent)).toBe("authored_no_delivery");
		expect(stage(database, ids.nonSilent)).toBe("authored");
		expect(stage(database, ids.unparseable)).toBe("authored");
		expect(database.monitors.authoredOutput(ids.structuredSilent)).toBeUndefined();
		expect(database.memory.get(`monitor-event-intent:${ids.structuredSilent}`)?.payload_json).toBe(
			oldPayloads.structuredSilent,
		);
		expect(database.memory.get(`monitor-event-intent:${ids.bareSilent}`)?.payload_json).toBe(oldPayloads.bareSilent);
	} finally {
		await pipeline?.drain();
		pipeline?.dispose();
		database?.close();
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
	["deliver false with blank note", (eventId: string) => [{ eventId, note: "  \n ", deliver: false }]],
	["deliver false with an empty note", (eventId: string) => [{ eventId, note: "", deliver: false }]],
	["deliver false with a silence marker", (eventId: string) => [{ eventId, note: "[SILENT]", deliver: false }]],
	[
		"deliver false with a closing silence marker",
		(eventId: string) => [{ eventId, note: "Checked everything.\n\n[SILENT]", deliver: false }],
	],
	[
		"deliver true with a closing NO_REPLY marker",
		(eventId: string) => [{ eventId, note: "Checked everything.\n\n[NO_REPLY]", deliver: true }],
	],
	[
		"deliver false with a closing NO_REPLY marker",
		(eventId: string) => [{ eventId, note: "Checked everything.\n\n[NO_REPLY]", deliver: false }],
	],
	[
		"deliver false with a closing NO REPLY marker",
		(eventId: string) => [{ eventId, note: "Checked everything.\n\n[NO REPLY]", deliver: false }],
	],
	[
		"deliver true with a leading SILENT marker followed by prose",
		(eventId: string) => [{ eventId, note: "[SILENT] Build finished; all checks green.", deliver: true }],
	],
	[
		"deliver false with a leading SILENT marker followed by prose",
		(eventId: string) => [{ eventId, note: "[SILENT] Checked every queue; no change.", deliver: false }],
	],
	[
		"deliver true with a leading NO_REPLY marker followed by prose",
		(eventId: string) => [{ eventId, note: "[NO_REPLY] Deploy still pending.", deliver: true }],
	],
	[
		"deliver true with a trailing bare NO_REPLY token",
		(eventId: string) => [{ eventId, note: "Checked everything. NO_REPLY", deliver: true }],
	],
	[
		"deliver true with a trailing bare SILENT token",
		(eventId: string) => [{ eventId, note: "Build green; all checks passed. SILENT", deliver: true }],
	],
	[
		"deliver false with a trailing bare NO_REPLY token",
		(eventId: string) => [{ eventId, note: "Checked every queue; no change. NO_REPLY", deliver: false }],
	],
	[
		"deliver true with a trailing bare NO REPLY token",
		(eventId: string) => [{ eventId, note: "Checked everything. NO REPLY", deliver: true }],
	],
	[
		"deliver false with a trailing bare NO REPLY token",
		(eventId: string) => [{ eventId, note: "Checked every queue; no change. NO REPLY", deliver: false }],
	],
	[
		"a response over the 16 KiB ceiling",
		(eventId: string) => [{ eventId, note: `Commit abc1234. ${"a".repeat(16 * 1024)}`, deliver: true }],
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
		expect(stage(database, eventId)).not.toBe("authored_no_delivery");
		expect(database.monitors.authoredOutput(eventId)).toBeUndefined();
		expect(database.monitors.eventSettlement(eventId)).toBeDefined();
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

test("entry budgets keep every permitted batch size within the 16 KiB result ceiling", () => {
	const {
		authoringEntryBudgetBytes: budget,
		MAX_BURST_EVENTS_PER_TURN: cap,
		MAX_CHANGE_ONLY_BURST_EVENTS_PER_TURN: changeCap,
		MIN_AUTHORING_ENTRY_BYTES: minimum,
		MIN_CHANGE_ONLY_AUTHORING_ENTRY_BYTES: changeMinimum,
		MONITOR_AUTHORING_RESULT_MAX_BYTES: ceiling,
	} = propagateModule;
	expect(ceiling).toBe(16 * 1024);
	expect(cap).toBe(32);
	expect(changeCap).toBe(8);
	const eventId = "00000000-0000-0000-0000-000000000000";
	const overhead = Buffer.byteLength(JSON.stringify({ eventId, note: "", deliver: false }), "utf8");
	for (let count = 1; count <= cap; count++) {
		const entry = { eventId, note: "x".repeat(budget(count) - overhead), deliver: false };
		expect(Buffer.byteLength(JSON.stringify(Array(count).fill(entry)), "utf8")).toBeLessThanOrEqual(ceiling);
		expect(budget(count)).toBeGreaterThanOrEqual(minimum);
	}
	expect(budget(changeCap)).toBeGreaterThanOrEqual(changeMinimum);
});

test("a long single-event report within the response ceiling is delivered intact", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-long-"));
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		const note = `Merged PR #42 at commit abc1234.\n${"검증 결과를 기록했습니다.\n".repeat(200)}`.trim();
		expect(Buffer.byteLength(note, "utf8")).toBeGreaterThan(6_000);
		const ctx = await openPipeline(directory, (prompt) =>
			JSON.stringify(eventsFromPrompt(prompt).map(({ eventId }) => ({ eventId, note, deliver: true }))),
		);
		database = ctx.database;
		pipeline = ctx.propagator;
		const monitor = ctx.registry.add({
			name: "deliver-long",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["long.tick"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const eventId = await pipeline.submitAwaitable(monitor.monitorId, "long.tick", { n: 1 });
		expect(database.monitors.failure(eventId)).toBeUndefined();
		expect(database.monitors.authoredOutput(eventId)).toBe(note);
		expect(database.outbox.rows()).toHaveLength(1);
	} finally {
		await pipeline?.drain();
		pipeline?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a completed operation with a truncated result releases its saved pointer without re-authoring", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-deliver-truncated-"));
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "truncated-result",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["truncated.tick"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const eventId = crypto.randomUUID();
		const sessionId = "truncated-session";
		const opRef = "gw-m-truncated";
		const now = Date.now();
		database.transaction((tx) => {
			database!.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "truncated.tick",
				payloadJson: JSON.stringify({ id: eventId }),
				firedAt: new Date(now).toISOString(),
			});
			database!.monitors.eventUpdate(tx, eventId, "failed_no_retry");
			database!.monitors.failureRecord(tx, eventId, "authoring_turn_unresolved", "unresolved");
			database!.core.metaSet(
				`monitor_authoring_turn:${eventId}`,
				JSON.stringify({ sessionId, opRef, eventIds: [eventId], explicitDeliver: true }),
			);
		});
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId }),
			respond: async () => {
				throw new Error("truncated completed operation must not re-author");
			},
		});
		sessionPort.seedOperation(opRef, sessionId, "terminal_ok", "ignored");
		sessionPort.setWorkerOutputFixture(opRef, {
			exitCode: 0,
			stdout: JSON.stringify({
				ok: true,
				result: {
					kind: "prompt",
					clientRef: opRef,
					status: "terminal_ok",
					receiptState: "present",
					// Later than the seeded start even on a loaded host.
					terminalAt: now + 60_000,
					content: { version: 1, type: "text", text: "{", byteLength: 1, truncated: true },
				},
			}),
			stderr: "",
		});
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		await pipeline.reconcile();
		await pipeline.drain();
		expect(database.monitors.eventGet(eventId)?.stage).toBe("failed_no_retry");
		expect(database.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		expect(database.monitors.authoredOutput(eventId)).toBeUndefined();
		expect(database.monitors.failure(eventId)?.code).toBe("authoring_result_unreadable");
		expect(database.monitors.failure(eventId)?.detail).toContain("permanently truncated");
		expect(database.monitors.eventSettlement(eventId)).toMatchObject({
			outcome: "side_effects_unverified",
			committed: false,
			idempotencyKey: `monitor-event:${eventId}`,
			protocolReason: "protocol_off_contract",
		});
		const retry = pipeline.retry(eventId);
		expect(retry.done).toBe(false);
		expect(retry.reason).toBe("side_effects_unverified");
		expect(sessionPort.sendAttempts).toHaveLength(0);
	} finally {
		await pipeline?.drain();
		pipeline?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});
