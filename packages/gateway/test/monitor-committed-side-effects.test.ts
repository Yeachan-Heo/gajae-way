import { expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DeliveryService } from "../src/delivery/delivery";
import { findCommittedMonitorEventFiles, MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";
import { sessionPortFromScript } from "./session-port.fake";

const EVENT_SCAN_FILE_BYTES = 512 * 1024;

async function workspaceWithEventAxis(): Promise<string> {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-scan-"));
	await mkdir(join(directory, "memory", "events", "2026", "12"), { recursive: true });
	return directory;
}

/** Eight budget-filling files directly under the axis hide any child directory from content scanning. */
async function exhaustEventByteBudget(eventsDir: string): Promise<void> {
	for (let index = 0; index < 8; index++)
		await writeFile(join(eventsDir, `unrelated-${index}.bin`), Buffer.alloc(EVENT_SCAN_FILE_BYTES, 120));
}

test("an exhausted committed-file scan is incomplete and never reads as a clean empty result", async () => {
	const directory = await workspaceWithEventAxis();
	const eventsDir = join(directory, "memory", "events");
	const eventId = crypto.randomUUID();
	try {
		await exhaustEventByteBudget(eventsDir);
		await writeFile(
			join(eventsDir, "2026", "12", `sns-research-${eventId.slice(0, 8)}-event.json`),
			JSON.stringify({ eventId }),
		);
		const scan = await findCommittedMonitorEventFiles(directory, [eventId]);
		expect(scan.matches.size).toBe(0);
		expect(scan.complete).toBe(false);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a complete committed-file scan proves absence and still finds a child-directory match", async () => {
	const directory = await workspaceWithEventAxis();
	const eventsDir = join(directory, "memory", "events");
	const eventId = crypto.randomUUID();
	try {
		await writeFile(join(eventsDir, "unrelated.txt"), "nothing committed");
		const absent = await findCommittedMonitorEventFiles(directory, [eventId]);
		expect(absent.matches.size).toBe(0);
		expect(absent.complete).toBe(true);

		const eventFile = `memory/events/2026/12/sns-research-${eventId.slice(0, 8)}-event.json`;
		await writeFile(
			join(directory, ...eventFile.split("/")),
			JSON.stringify({ eventId, outcome: "stale_already_covered_noop" }),
		);
		const present = await findCommittedMonitorEventFiles(directory, [eventId]);
		expect(present.matches.get(eventId)).toBe(eventFile);
		expect(present.complete).toBe(true);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a directory symlink beneath the event axis is traversed instead of silently skipped", async () => {
	const directory = await workspaceWithEventAxis();
	const eventsDir = join(directory, "memory", "events");
	const evidenceDir = join(directory, "mounted-evidence");
	const eventId = crypto.randomUUID();
	try {
		await mkdir(evidenceDir, { recursive: true });
		// Generic filename: only the content scan can attribute it, so a skipped link
		// would report a provably clean scan while the side effect exists.
		await writeFile(join(evidenceDir, "notes.json"), JSON.stringify({ eventId, outcome: "committed" }));
		await symlink(evidenceDir, join(eventsDir, "2026", "12", "mounted"));
		const scan = await findCommittedMonitorEventFiles(directory, [eventId]);
		expect(scan.matches.get(eventId)).toBe("memory/events/2026/12/mounted/notes.json");
		expect(scan.complete).toBe(true);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a directory symlink cycle terminates instead of looping the scan", async () => {
	const directory = await workspaceWithEventAxis();
	const eventsDir = join(directory, "memory", "events");
	const eventId = crypto.randomUUID();
	try {
		await symlink(eventsDir, join(eventsDir, "2026", "12", "loop"));
		const scan = await findCommittedMonitorEventFiles(directory, [eventId]);
		// The cycle adds no content the scan had not already walked, so absence stays proven.
		expect(scan.matches.size).toBe(0);
		expect(scan.complete).toBe(true);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a missing event axis still yields a complete scan", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-scan-missing-"));
	const eventId = crypto.randomUUID();
	try {
		const scan = await findCommittedMonitorEventFiles(directory, [eventId]);
		expect(scan.matches.size).toBe(0);
		expect(scan.complete).toBe(true);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test.skipIf(process.getuid?.() === 0)("an unreadable directory makes the committed-file scan incomplete", async () => {
	const directory = await workspaceWithEventAxis();
	const blocked = join(directory, "memory", "events", "2026", "blocked");
	const eventId = crypto.randomUUID();
	try {
		await mkdir(blocked, { recursive: true });
		await chmod(blocked, 0o000);
		const scan = await findCommittedMonitorEventFiles(directory, [eventId]);
		expect(scan.matches.size).toBe(0);
		expect(scan.complete).toBe(false);
	} finally {
		await chmod(blocked, 0o700).catch(() => {});
		await rm(directory, { recursive: true, force: true });
	}
});

test("an unparseable authoring response after the event file committed settles terminally without replay", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-committed-response-"));
	const repo = join(directory, "workspace");
	const eventDir = join(repo, "memory", "events", "2026", "12");
	await mkdir(eventDir, { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "sns-research",
		trigger: { kind: "cron", schedule: "30 3 * * *", timezone: "UTC" },
		eventTypes: ["sns.research"],
		burstPolicy: "serialize",
	});
	let responds = 0;
	let sideEffectWrites = 0;
	const sessionPort = sessionPortFromScript({
		bind: async () => ({ sessionId: "event-session" }),
		respond: async (_sessionId, text) => {
			responds++;
			const events = JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
			for (const { eventId } of events) {
				sideEffectWrites++;
				await writeFile(
					join(eventDir, `sns-research-${eventId.slice(0, 8)}-20261220T0330-event.json`),
					JSON.stringify({ eventId, outcome: "stale_already_covered_noop" }),
				);
			}
			return "I wrote and committed the event file, but this final envelope is not parseable JSON";
		},
	});
	const pipeline = new MonitorPropagator({
		database,
		registry,
		sessionPort,
		repo,
		memory: { enqueueExistingId() {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
	});
	let eventId: string | undefined;
	try {
		eventId = await pipeline.submitAwaitable(monitor.monitorId, "sns.research", {});
		const event = database.monitors.eventGet(eventId);
		expect(event?.stage).toBe("failed_no_retry");
		expect(database.monitors.eventSettlement(eventId)).toEqual({
			outcome: "committed_envelope_unreadable",
			committed: true,
			idempotencyKey: `monitor-event:${eventId}`,
			eventFile: `memory/events/2026/12/sns-research-${eventId.slice(0, 8)}-20261220T0330-event.json`,
			protocolReason: "protocol_unparseable_json",
			detectedAt: expect.any(String),
		});
		const failure = database.monitors.failure(eventId);
		expect(failure?.code).toBe("authoring_response_invalid_committed");
		expect(failure?.detail).toContain(`monitor-event:${eventId}`);
		expect(failure?.protocol_reason).toBe("protocol_unparseable_json");

		expect(pipeline.retry(eventId)).toEqual({
			eventId,
			done: false,
			reason: "side_effects_committed",
		});
		await pipeline.reconcile();
		expect(responds).toBe(1);
		expect(sideEffectWrites).toBe(1);
	} finally {
		await pipeline.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("an unparseable authoring response with an incomplete committed-file scan holds the event without replay", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-scan-incomplete-"));
	const repo = join(directory, "workspace");
	const eventsDir = join(repo, "memory", "events");
	const eventDir = join(eventsDir, "2026", "12");
	await mkdir(eventDir, { recursive: true });
	await exhaustEventByteBudget(eventsDir);
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "sns-research-scan",
		trigger: { kind: "cron", schedule: "30 3 * * *", timezone: "UTC" },
		eventTypes: ["sns.research"],
		burstPolicy: "serialize",
	});
	let responds = 0;
	let sideEffectWrites = 0;
	const sessionPort = sessionPortFromScript({
		bind: async () => ({ sessionId: "event-session" }),
		respond: async (_sessionId, text) => {
			responds++;
			const events = JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
			for (const { eventId } of events) {
				sideEffectWrites++;
				await writeFile(
					join(eventDir, `sns-research-${eventId.slice(0, 8)}-20261220T0330-event.json`),
					JSON.stringify({ eventId, outcome: "stale_already_covered_noop" }),
				);
			}
			return "I wrote and committed the event file, but this final envelope is not parseable JSON";
		},
	});
	const pipeline = new MonitorPropagator({
		database,
		registry,
		sessionPort,
		repo,
		memory: { enqueueExistingId() {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
	});
	let eventId: string | undefined;
	try {
		eventId = await pipeline.submitAwaitable(monitor.monitorId, "sns.research", {});
		const event = database.monitors.eventGet(eventId);
		// The matching file exists under the child directory, but the byte budget was
		// exhausted first, so absence is unproven and the event is held, not retried.
		expect(event?.stage).toBe("failed_no_retry");
		expect(database.monitors.eventSettlement(eventId)).toEqual({
			outcome: "side_effect_scan_incomplete",
			committed: false,
			idempotencyKey: `monitor-event:${eventId}`,
			protocolReason: "protocol_unparseable_json",
			detectedAt: expect.any(String),
		});
		const failure = database.monitors.failure(eventId);
		expect(failure?.code).toBe("authoring_response_invalid_scan_incomplete");
		expect(failure?.detail).toContain("side_effect_scan_incomplete");
		expect(failure?.protocol_reason).toBe("protocol_unparseable_json");

		expect(pipeline.retry(eventId)).toEqual({
			eventId,
			done: false,
			reason: "side_effect_scan_incomplete",
		});
		await pipeline.reconcile();
		expect(responds).toBe(1);
		expect(sideEffectWrites).toBe(1);
	} finally {
		await pipeline.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});
