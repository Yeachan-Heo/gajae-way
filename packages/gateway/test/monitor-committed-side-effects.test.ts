import { expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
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

test("a re-rooted events axis is scanned instead of the default root", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-scan-reroot-"));
	const eventId = crypto.randomUUID();
	const eventFile = `memory/journal/2026/${eventId.slice(0, 8)}-event.json`;
	try {
		await mkdir(join(directory, "memory", "journal", "2026"), { recursive: true });
		await writeFile(
			join(directory, "memory", "axes.json"),
			JSON.stringify({ axes: [{ id: "events", root: "journal" }] }),
		);
		await writeFile(join(directory, ...eventFile.split("/")), JSON.stringify({ eventId, outcome: "committed" }));
		const scan = await findCommittedMonitorEventFiles(directory, [eventId]);
		expect(scan.matches.get(eventId)).toBe(eventFile);
		expect(scan.complete).toBe(true);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a malformed memory registry makes the committed-file scan incomplete", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-scan-axes-"));
	const eventId = crypto.randomUUID();
	try {
		await mkdir(join(directory, "memory"), { recursive: true });
		await writeFile(join(directory, "memory", "axes.json"), "not a registry");
		const scan = await findCommittedMonitorEventFiles(directory, [eventId]);
		expect(scan.matches.size).toBe(0);
		expect(scan.complete).toBe(false);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a shared eight-character prefix never settles a different event as committed", async () => {
	const directory = await workspaceWithEventAxis();
	const eventDir = join(directory, "memory", "events", "2026", "12");
	const current = "abcdef12-1111-4111-8111-111111111111";
	const older = "abcdef12-2222-4222-8222-222222222222";
	try {
		// The older event's file shares the current event's eight-character prefix,
		// but neither its name nor its content proves the current event committed.
		await writeFile(
			join(eventDir, `sns-research-${older.slice(0, 8)}-${older}-event.json`),
			JSON.stringify({ eventId: older, outcome: "older" }),
		);
		const scan = await findCommittedMonitorEventFiles(directory, [current]);
		expect(scan.matches.size).toBe(0);
		expect(scan.complete).toBe(false);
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
		await expect(pipeline.resolve(eventId, "checked the turn by hand")).resolves.toEqual({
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
		await expect(pipeline.resolve(eventId, "checked the turn by hand")).resolves.toEqual({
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

async function cleanProtocolFailureFixture(label: string, sideEffects: "none" | "tasks") {
	const directory = await mkdtemp(join(tmpdir(), `gajaeway-monitor-${label}-`));
	const repo = join(directory, "workspace");
	await mkdir(join(repo, "memory", "events", "2026", "12"), { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: `sns-research-${label}`,
		trigger: { kind: "cron", schedule: "30 3 * * *", timezone: "UTC" },
		eventTypes: ["sns.research"],
		burstPolicy: "serialize",
	});
	let responds = 0;
	let tasksWrites = 0;
	const sessionPort = sessionPortFromScript({
		bind: async () => ({ sessionId: "event-session" }),
		respond: async (_sessionId, text) => {
			responds++;
			const events = JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
			if (responds === 1) {
				if (sideEffects === "tasks") {
					await mkdir(join(repo, "memory", "tasks"), { recursive: true });
					for (const { eventId } of events) {
						tasksWrites++;
						await writeFile(join(repo, "memory", "tasks", `${eventId}.json`), JSON.stringify({ eventId }));
					}
				}
				return "the final envelope is not parseable JSON";
			}
			return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "re-authored", deliver: true })));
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
	return {
		monitorId: monitor.monitorId,
		database,
		pipeline,
		repo,
		submit: () => pipeline.submitAwaitable(monitor.monitorId, "sns.research", {}),
		responds: () => responds,
		tasksWrites: () => tasksWrites,
		cleanup: async () => {
			await pipeline.drain();
			database.close();
			await rm(directory, { recursive: true, force: true });
		},
	};
}

test("a clean events-axis scan after a non-events write stays held as unverified", async () => {
	const fixture = await cleanProtocolFailureFixture("unverified", "tasks");
	try {
		const eventId = await fixture.submit();
		// The turn wrote only to the tasks axis before its invalid envelope. The
		// events-axis scan is complete and clean, which is exactly why it cannot
		// authorize replay on its own.
		expect(fixture.tasksWrites()).toBe(1);
		await expect(readFile(join(fixture.repo, "memory", "tasks", `${eventId}.json`), "utf8")).resolves.toContain(
			eventId,
		);
		expect(fixture.database.monitors.eventGet(eventId)?.stage).toBe("failed_no_retry");
		expect(fixture.database.monitors.eventSettlement(eventId)).toEqual({
			outcome: "side_effects_unverified",
			committed: false,
			idempotencyKey: `monitor-event:${eventId}`,
			protocolReason: "protocol_unparseable_json",
			detectedAt: expect.any(String),
		});
		const failure = fixture.database.monitors.failure(eventId);
		expect(failure?.code).toBe("authoring_response_invalid_side_effects_unverified");
		expect(failure?.detail).toContain("side_effects_unverified");

		expect(fixture.pipeline.retry(eventId)).toEqual({
			eventId,
			done: false,
			reason: "side_effects_unverified",
		});
		await fixture.pipeline.reconcile();
		expect(fixture.responds()).toBe(1);
		expect(fixture.tasksWrites()).toBe(1);
	} finally {
		await fixture.cleanup();
	}
});

test("an evidence-backed operator resolution replays a clean-scan hold exactly once", async () => {
	const fixture = await cleanProtocolFailureFixture("resolve", "none");
	try {
		const eventId = await fixture.submit();
		expect(fixture.database.monitors.eventGet(eventId)?.stage).toBe("failed_no_retry");
		await expect(fixture.pipeline.resolve(eventId, " ")).resolves.toEqual({
			eventId,
			done: false,
			reason: "evidence_required",
		});
		await expect(fixture.pipeline.resolve(eventId, "x".repeat(1001))).resolves.toEqual({
			eventId,
			done: false,
			reason: "evidence_too_long",
		});
		const evidence = "inspected the transcript and every axis: the turn wrote nothing";
		await expect(fixture.pipeline.resolve(eventId, evidence)).resolves.toEqual({
			eventId,
			done: true,
			previousStage: "failed_no_retry",
		});
		for (
			let attempt = 0;
			attempt < 400 && fixture.database.monitors.eventGet(eventId)?.stage !== "authored_no_delivery";
			attempt++
		)
			await Bun.sleep(5);
		expect(fixture.responds()).toBe(2);
		expect(fixture.database.monitors.eventGet(eventId)?.stage).toBe("authored_no_delivery");
		expect(fixture.database.monitors.eventSettlement(eventId)).toMatchObject({
			outcome: "side_effects_unverified",
			committed: false,
			resolution: { evidence, scan: "complete", resolvedAt: expect.any(String) },
		});
		expect(fixture.database.monitors.failure(eventId)?.code).toBe("operator_resolved_side_effects");
		await expect(fixture.pipeline.resolve(eventId, evidence)).resolves.toEqual({
			eventId,
			done: false,
			reason: "already_resolved",
		});
	} finally {
		await fixture.cleanup();
	}
});

test("resolution refuses an event without a side-effect settlement", async () => {
	const fixture = await cleanProtocolFailureFixture("no-settlement", "none");
	try {
		const eventId = crypto.randomUUID();
		fixture.database.transaction((tx) => {
			fixture.database.monitors.eventCreate(tx, {
				eventId,
				monitorId: fixture.monitorId,
				eventType: "sns.research",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			fixture.database.monitors.eventUpdate(tx, eventId, "failed");
		});
		await expect(fixture.pipeline.resolve(eventId, "checked")).resolves.toEqual({
			eventId,
			done: false,
			reason: "no_settlement",
		});
	} finally {
		await fixture.cleanup();
	}
});

test("an intermediate-head clean-scan settlement is read back as held, not replayed", async () => {
	const fixture = await cleanProtocolFailureFixture("intermediate", "none");
	try {
		const eventId = crypto.randomUUID();
		const detectedAt = new Date().toISOString();
		fixture.database.transaction((tx) => {
			fixture.database.monitors.eventCreate(tx, {
				eventId,
				monitorId: fixture.monitorId,
				eventType: "sns.research",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			fixture.database.monitors.failureRecord(tx, eventId, "authoring_response_invalid", "intermediate head", {
				protocolFailure: {
					reason: "protocol_unparseable_json",
					responseByteLength: 20,
					responseEntryCount: null,
				},
			});
			fixture.database.monitors.eventUpdate(tx, eventId, "failed");
			fixture.database.core.metaSet(
				`monitor_event_settlement:${eventId}`,
				JSON.stringify({
					outcome: "no_committed_side_effect",
					committed: false,
					idempotencyKey: `monitor-event:${eventId}`,
					protocolReason: "protocol_unparseable_json",
					detectedAt,
				}),
			);
		});
		expect(fixture.database.monitors.eventSettlement(eventId)).toEqual({
			outcome: "side_effects_unverified",
			committed: false,
			idempotencyKey: `monitor-event:${eventId}`,
			protocolReason: "protocol_unparseable_json",
			detectedAt,
		});
		expect(fixture.pipeline.retry(eventId)).toEqual({
			eventId,
			done: false,
			reason: "side_effects_unverified",
		});
		await fixture.pipeline.reconcile();
		expect(fixture.responds()).toBe(0);
		expect(fixture.database.monitors.eventGet(eventId)?.stage).toBe("failed");
		await expect(fixture.pipeline.resolve(eventId, "checked every axis: nothing was written")).resolves.toEqual({
			eventId,
			done: true,
			previousStage: "failed",
		});
	} finally {
		await fixture.cleanup();
	}
});

async function malformedChangeOnlyMetadataFixture(
	label: string,
	metadata: { readonly factKey?: unknown; readonly revision?: unknown },
) {
	const directory = await mkdtemp(join(tmpdir(), `gajaeway-monitor-${label}-`));
	const repo = join(directory, "workspace");
	const eventDir = join(repo, "memory", "events", "2026", "12");
	await mkdir(eventDir, { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: `sns-research-${label}`,
		trigger: { kind: "cron", schedule: "30 3 * * *", timezone: "UTC" },
		eventTypes: ["sns.research"],
		changeOnlyPolicy: true,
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
					JSON.stringify({ eventId, outcome: "committed" }),
				);
			}
			return JSON.stringify(
				events.map(({ eventId }) => ({
					eventId,
					note: "updated fact",
					deliver: true,
					...metadata,
				})),
			);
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
	return {
		database,
		pipeline,
		submit: () => pipeline.submitAwaitable(monitor.monitorId, "sns.research", {}),
		responds: () => responds,
		sideEffectWrites: () => sideEffectWrites,
		cleanup: async () => {
			await pipeline.drain();
			database.close();
			await rm(directory, { recursive: true, force: true });
		},
	};
}

for (const [label, metadata] of [
	["factkey", { factKey: "invalid fact key", revision: "v1" }],
	["revision", { factKey: "repo/pr/1017", revision: "invalid revision" }],
] as const) {
	test(`malformed change-only ${label} metadata after the event file committed settles terminally without replay`, async () => {
		const fixture = await malformedChangeOnlyMetadataFixture(label, metadata);
		try {
			const eventId = await fixture.submit();
			const eventFile = `memory/events/2026/12/sns-research-${eventId.slice(0, 8)}-20261220T0330-event.json`;
			expect(fixture.database.monitors.eventGet(eventId)?.stage).toBe("failed_no_retry");
			expect(fixture.database.monitors.eventSettlement(eventId)).toEqual({
				outcome: "committed_envelope_unreadable",
				committed: true,
				idempotencyKey: `monitor-event:${eventId}`,
				eventFile,
				protocolReason: "protocol_off_contract",
				detectedAt: expect.any(String),
			});
			const failure = fixture.database.monitors.failure(eventId);
			expect(failure?.code).toBe("authoring_response_invalid_committed");
			expect(failure?.detail).toContain(`monitor-event:${eventId}`);
			expect(failure?.protocol_reason).toBe("protocol_off_contract");
			expect(fixture.database.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();

			expect(fixture.pipeline.retry(eventId)).toEqual({
				eventId,
				done: false,
				reason: "side_effects_committed",
			});
			await fixture.pipeline.reconcile();
			expect(fixture.responds()).toBe(1);
			expect(fixture.sideEffectWrites()).toBe(1);
			expect(fixture.database.monitors.eventGet(eventId)?.stage).toBe("failed_no_retry");
			expect(fixture.database.monitors.eventSettlement(eventId)).toEqual({
				outcome: "committed_envelope_unreadable",
				committed: true,
				idempotencyKey: `monitor-event:${eventId}`,
				eventFile,
				protocolReason: "protocol_off_contract",
				detectedAt: expect.any(String),
			});
		} finally {
			await fixture.cleanup();
		}
	});
}

async function interruptedProtocolFailureFixture(stage: "dispatched" | "failed", committed = true) {
	const directory = await mkdtemp(join(tmpdir(), `gajaeway-monitor-interrupted-${stage}-`));
	const repo = join(directory, "workspace");
	const eventDir = join(repo, "memory", "events", "2026", "12");
	await mkdir(eventDir, { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: `sns-research-${stage}`,
		trigger: { kind: "cron", schedule: "30 3 * * *", timezone: "UTC" },
		eventTypes: ["sns.research"],
		burstPolicy: "serialize",
	});
	const eventId = crypto.randomUUID();
	database.transaction((tx) => {
		database.monitors.eventCreate(tx, {
			eventId,
			monitorId: monitor.monitorId,
			eventType: "sns.research",
			payloadJson: "{}",
			firedAt: new Date().toISOString(),
		});
		database.monitors.eventUpdate(tx, eventId, stage);
		if (stage === "failed")
			database.monitors.failureRecord(tx, eventId, "authoring_response_invalid", "base-version protocol failure", {
				protocolFailure: {
					reason: "protocol_unparseable_json",
					responseByteLength: 20,
					responseEntryCount: null,
				},
			});
	});
	const eventFile = `memory/events/2026/12/sns-research-${eventId.slice(0, 8)}-20261220T0330-event.json`;
	if (committed)
		await writeFile(join(repo, ...eventFile.split("/")), JSON.stringify({ eventId, outcome: "committed" }));
	let prompts = 0;
	const sessionPort = sessionPortFromScript({
		bind: async () => ({ sessionId: "event-session" }),
		respond: async (_sessionId, text) => {
			prompts++;
			const events = JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
			return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "re-authored", deliver: true })));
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
	return {
		directory,
		database,
		pipeline,
		eventId,
		eventFile,
		prompts: () => prompts,
		cleanup: async () => {
			await pipeline.drain();
			database.close();
			await rm(directory, { recursive: true, force: true });
		},
	};
}

test("a dispatched row left after pointer retirement is classified before a fresh request", async () => {
	const fixture = await interruptedProtocolFailureFixture("dispatched");
	try {
		await fixture.pipeline.reconcile();
		expect(fixture.database.monitors.eventGet(fixture.eventId)?.stage).toBe("failed_no_retry");
		expect(fixture.database.monitors.eventSettlement(fixture.eventId)).toEqual({
			outcome: "committed_envelope_unreadable",
			committed: true,
			idempotencyKey: `monitor-event:${fixture.eventId}`,
			eventFile: fixture.eventFile,
			protocolReason: "protocol_off_contract",
			detectedAt: expect.any(String),
		});
		expect(fixture.database.monitors.failure(fixture.eventId)?.code).toBe("authoring_response_invalid_committed");
		expect(fixture.prompts()).toBe(0);
		expect(fixture.pipeline.retry(fixture.eventId)).toEqual({
			eventId: fixture.eventId,
			done: false,
			reason: "side_effects_committed",
		});
	} finally {
		await fixture.cleanup();
	}
});

test("a base-version failed protocol row is classified before a fresh request", async () => {
	const fixture = await interruptedProtocolFailureFixture("failed");
	try {
		await fixture.pipeline.reconcile();
		expect(fixture.database.monitors.eventGet(fixture.eventId)?.stage).toBe("failed_no_retry");
		expect(fixture.database.monitors.eventSettlement(fixture.eventId)).toEqual({
			outcome: "committed_envelope_unreadable",
			committed: true,
			idempotencyKey: `monitor-event:${fixture.eventId}`,
			eventFile: fixture.eventFile,
			protocolReason: "protocol_unparseable_json",
			detectedAt: expect.any(String),
		});
		expect(fixture.database.monitors.failure(fixture.eventId)?.code).toBe("authoring_response_invalid_committed");
		expect(fixture.prompts()).toBe(0);
	} finally {
		await fixture.cleanup();
	}
});

test("a legacy protocol-invalid row with a complete clean scan is held, not re-authored", async () => {
	const fixture = await interruptedProtocolFailureFixture("failed", false);
	try {
		await fixture.pipeline.reconcile();
		expect(fixture.prompts()).toBe(0);
		expect(fixture.database.monitors.eventGet(fixture.eventId)?.stage).toBe("failed_no_retry");
		expect(fixture.database.monitors.authoredOutput(fixture.eventId)).toBeUndefined();
		expect(fixture.database.monitors.eventSettlement(fixture.eventId)).toEqual({
			outcome: "side_effects_unverified",
			committed: false,
			idempotencyKey: `monitor-event:${fixture.eventId}`,
			protocolReason: "protocol_unparseable_json",
			detectedAt: expect.any(String),
		});
		expect(fixture.database.monitors.failure(fixture.eventId)?.code).toBe(
			"authoring_response_invalid_side_effects_unverified",
		);
		expect(fixture.pipeline.retry(fixture.eventId)).toEqual({
			eventId: fixture.eventId,
			done: false,
			reason: "side_effects_unverified",
		});
	} finally {
		await fixture.cleanup();
	}
});

test("a crash after the dispatched fence keeps the saved operation and never re-authors", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-crash-window-"));
	const repo = join(directory, "workspace");
	const eventDir = join(repo, "memory", "events", "2026", "12");
	await mkdir(eventDir, { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "sns-research-crash",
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
	const originalSettlementSet = database.monitors.eventSettlementSet;
	let crash = true;
	let onCrash: (() => void) | undefined;
	const crashed = new Promise<void>((resolve) => {
		onCrash = resolve;
	});
	database.monitors.eventSettlementSet = (eventId, settlement) => {
		if (crash) {
			crash = false;
			onCrash?.();
			throw new Error("simulated crash after dispatched fence");
		}
		originalSettlementSet.call(database.monitors, eventId, settlement);
	};
	let eventId: string;
	try {
		eventId = pipeline.submit(monitor.monitorId, "sns.research", {});
		await crashed;
		// Let the background dispatch chain unwind its finally block.
		await Bun.sleep(10);
	} finally {
		database.monitors.eventSettlementSet = originalSettlementSet;
	}
	try {
		// The crash happened after the dispatched fence and before settlement: the
		// pointer is still the only recovery identity, so recovery must reuse it.
		expect(database.monitors.eventGet(eventId)?.stage).toBe("dispatched");
		expect(database.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeDefined();
		expect(database.monitors.eventSettlement(eventId)).toBeUndefined();
		await pipeline.reconcile();
		expect(database.monitors.eventGet(eventId)?.stage).toBe("failed_no_retry");
		expect(database.monitors.eventSettlement(eventId)).toEqual({
			outcome: "committed_envelope_unreadable",
			committed: true,
			idempotencyKey: `monitor-event:${eventId}`,
			eventFile: `memory/events/2026/12/sns-research-${eventId.slice(0, 8)}-20261220T0330-event.json`,
			protocolReason: "protocol_unparseable_json",
			detectedAt: expect.any(String),
		});
		expect(responds).toBe(1);
		expect(sideEffectWrites).toBe(1);
		expect(database.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
	} finally {
		await pipeline.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("protocol-failure provenance survives bounded failure-history pruning", async () => {
	const fixture = await interruptedProtocolFailureFixture("failed", false);
	try {
		fixture.database.transaction((tx) => {
			for (let index = 0; index < 21; index++)
				fixture.database.monitors.failureRecord(tx, fixture.eventId, "authoring_bind_failed", `later failure ${index}`);
		});
		expect(fixture.database.monitors.failure(fixture.eventId)?.protocol_reason).toBeNull();
		expect(fixture.database.monitors.protocolFailureReason(fixture.eventId)).toBe("protocol_unparseable_json");
		expect(fixture.database.monitors.eventRecovery(fixture.eventId)?.protocolFailures).toEqual([
			expect.objectContaining({ reason: "protocol_unparseable_json" }),
		]);
		expect(fixture.pipeline.retry(fixture.eventId)).toEqual({
			eventId: fixture.eventId,
			done: false,
			reason: "protocol_failure_unsettled",
		});
		await fixture.pipeline.reconcile();
		expect(fixture.database.monitors.eventGet(fixture.eventId)?.stage).toBe("failed_no_retry");
		expect(fixture.database.monitors.eventSettlement(fixture.eventId)).toMatchObject({
			outcome: "side_effects_unverified",
			committed: false,
			protocolReason: "protocol_unparseable_json",
		});
		expect(fixture.prompts()).toBe(0);
	} finally {
		await fixture.cleanup();
	}
});

test("legacy failure history at the pruning bound holds without protocol provenance", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-pruned-legacy-"));
	const repo = join(directory, "workspace");
	await mkdir(repo, { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "sns-research-pruned-legacy",
		trigger: { kind: "cron", schedule: "30 3 * * *", timezone: "UTC" },
		eventTypes: ["sns.research"],
		burstPolicy: "serialize",
	});
	const eventId = crypto.randomUUID();
	database.transaction((tx) => {
		database.monitors.eventCreate(tx, {
			eventId,
			monitorId: monitor.monitorId,
			eventType: "sns.research",
			payloadJson: "{}",
			firedAt: new Date().toISOString(),
		});
		database.monitors.eventUpdate(tx, eventId, "failed");
		for (let index = 0; index < 20; index++)
			database.monitors.failureRecord(tx, eventId, "authoring_bind_failed", `legacy failure ${index}`);
	});
	let prompts = 0;
	const pipeline = new MonitorPropagator({
		database,
		registry,
		sessionPort: sessionPortFromScript({
			bind: async () => ({ sessionId: "event-session" }),
			respond: async () => {
				prompts++;
				return "[]";
			},
		}),
		repo,
		memory: { enqueueExistingId() {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
	});
	try {
		expect(pipeline.retry(eventId)).toEqual({
			eventId,
			done: false,
			reason: "protocol_failure_unsettled",
		});
		await pipeline.reconcile();
		expect(prompts).toBe(0);
		expect(database.monitors.eventGet(eventId)?.stage).toBe("failed_no_retry");
		expect(database.monitors.eventSettlement(eventId)).toMatchObject({
			outcome: "side_effects_unverified",
			committed: false,
			protocolReason: "protocol_off_contract",
		});
		await expect(pipeline.resolve(eventId, "operator verified no side effects")).resolves.toEqual({
			eventId,
			done: true,
			previousStage: "failed_no_retry",
		});
	} finally {
		await pipeline.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});
