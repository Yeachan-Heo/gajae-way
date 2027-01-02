import { Database } from "bun:sqlite";
import { expect, spyOn, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { LOOPBACK_ORIGIN, originKey } from "@gajae-gateway/protocol";
import { MonitorRegistry } from "../src/monitors/registry";
import { type DatabaseStartupError, LATEST_SCHEMA_VERSION, Store, StoreCore } from "../src/store";

test("schema 53 preserves schema 52 queue history and permits inactive name reuse", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-queue-migration-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		initial.close();
		const old = new Database(path);
		old.exec(`
			DROP TABLE work_queue;
			CREATE TABLE work_queue (
				id TEXT PRIMARY KEY, conversation_origin_key TEXT NOT NULL, name TEXT NOT NULL, text TEXT NOT NULL,
				cwd TEXT, repo TEXT, base_ref TEXT, model TEXT, notify_origin_key TEXT,
				state TEXT NOT NULL CHECK(state IN ('queued','started','removed')),
				lane_attempt_name TEXT, created_at TEXT NOT NULL, last_error TEXT,
				UNIQUE(conversation_origin_key, name)
			);
			DELETE FROM schema_migrations WHERE version >= 53;
			INSERT INTO work_queue VALUES ('history', 'discord/channel/queue', 'reuse', 'task', '/tmp', NULL, NULL, NULL, NULL, 'removed', NULL, '2026-01-01', 'retained');
		`);
		old.close();
		const migrated = await Store.open(path);
		try {
			expect(migrated.transaction((tx) => migrated.workQueue.list(tx, "discord/channel/queue"))[0]).toMatchObject({
				id: "history",
				state: "removed",
				last_error: "retained",
			});
			const add = (id: string) =>
				migrated.transaction((tx) =>
					migrated.workQueue.add(tx, {
						id,
						originKey: "discord/channel/queue",
						name: "reuse",
						text: "new task",
						state: "queued",
						createdAt: "2026-01-02",
					}),
				);
			add("new");
			expect(() => add("duplicate")).toThrow("UNIQUE constraint failed");
			expect(migrated.transaction((tx) => migrated.workQueue.list(tx, "discord/channel/queue"))).toHaveLength(2);
		} finally {
			migrated.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("migrates the sessions foundation", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		expect(database.schemaVersion).toBe(LATEST_SCHEMA_VERSION);

		database.transaction((tx) =>
			database.memory.createIntent(tx, { id: "memory-schema", kind: "daily_capture", payloadJson: "{}" }),
		);
		expect(database.memory.rows()[0]).toMatchObject({
			state: "queued",
			attempts: 0,
			quarantine_reason: null,
		});
		database.transaction((tx) => database.memory.beginAttempt(tx, "memory-schema"));
		database.transaction((tx) => database.memory.quarantine(tx, "memory-schema", "Error: test failure"));
		expect(database.memory.rows()[0]).toMatchObject({
			state: "quarantined",
			attempts: 1,
			quarantine_reason: "Error: test failure",
		});
		database.transaction((tx) => database.bindings.bind(tx, "loopback/loopback/loopback", "session-1"));
		expect(database.bindings.getSession("loopback/loopback/loopback")).toBe("session-1");
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("durable monitor cron cursor combines slot claims and skips, then clears on removal", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-cron-cursor-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "cron-cursor",
			trigger: { kind: "cron", schedule: "0 * * * *" },
			eventTypes: ["cron.cursor"],
			enabled: true,
		});
		const claimedAt = new Date(Date.now() + 60_000).toISOString();
		expect(registry.cronCursor(monitor.monitorId)).toBeUndefined();
		expect(
			database.transaction((tx) =>
				database.monitors.slotClaimWithEvent(tx, {
					monitorId: monitor.monitorId,
					slotAt: claimedAt,
					eventId: crypto.randomUUID(),
					eventType: "cron.cursor",
					payloadJson: "{}",
				}),
			).admitted,
		).toBe(true);
		expect(registry.cronCursor(monitor.monitorId)).toBe(claimedAt);

		const skipped = {
			count: 2,
			oldest: new Date(Date.parse(claimedAt) + 60_000).toISOString(),
			newest: new Date(Date.parse(claimedAt) + 120_000).toISOString(),
		};
		const recordedAt = new Date(Date.parse(claimedAt) + 180_000).toISOString();
		expect(registry.recordCronSkip(monitor.monitorId, skipped, recordedAt)).toEqual({
			cursor: skipped.newest,
			skippedTotal: 2,
			lastSkip: { ...skipped, recordedAt },
		});
		expect(registry.cronCursor(monitor.monitorId)).toBe(skipped.newest);
		expect(registry.remove(monitor.monitorId)).toBe(true);
		expect(registry.cronState(monitor.monitorId)).toBeUndefined();
		expect(database.core.metaGet(`monitor_cron:${monitor.monitorId}`)).toBeUndefined();
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("removing a monitor settles its waiting events and slots; an in-flight event keeps its turn", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-monitor-remove-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "work-nudge",
			trigger: { kind: "cron", schedule: "*/30 * * * *" },
			eventTypes: ["work.nudge"],
			reportTo: { platform: "discord", kind: "channel", conversationId: "cleanup-room" },
			enabled: true,
		});
		const other = registry.add({
			name: "untouched",
			trigger: { kind: "cron", schedule: "0 * * * *" },
			eventTypes: ["other.nudge"],
			enabled: true,
		});
		const slotAt = (minutes: number) => new Date(Date.UTC(2026, 9, 14, 9, minutes)).toISOString();
		const admit = (monitorId: string, eventType: string, at: string) => {
			const eventId = crypto.randomUUID();
			const claim = database.transaction((tx) =>
				database.monitors.slotClaimWithEvent(tx, { monitorId, slotAt: at, eventId, eventType, payloadJson: "{}" }),
			);
			expect(claim.admitted).toBe(true);
			return eventId;
		};
		const waiting = admit(monitor.monitorId, "work.nudge", slotAt(0));
		const retrying = admit(monitor.monitorId, "work.nudge", slotAt(30));
		const inFlight = admit(monitor.monitorId, "work.nudge", slotAt(60));
		const unrelated = admit(other.monitorId, "other.nudge", slotAt(0));
		database.transaction((tx) => {
			database.monitors.eventUpdate(tx, retrying, "failed");
			database.monitors.eventUpdate(tx, inFlight, "dispatched", "batch-1");
		});

		expect(database.core.metaGet(`monitor_report_to:${monitor.monitorId}`)).toBe(
			JSON.stringify({ platform: "discord", kind: "channel", conversationId: "cleanup-room" }),
		);
		expect(registry.remove(monitor.monitorId)).toBe(true);
		expect(database.core.metaGet(`monitor_report_to:${monitor.monitorId}`)).toBeUndefined();

		for (const eventId of [waiting, retrying]) {
			expect(database.monitors.eventGet(eventId)).toMatchObject({ stage: "failed_no_retry" });
			expect(database.monitors.failure(eventId)).toMatchObject({ code: "monitor_removed" });
		}
		expect(database.monitors.eventGet(inFlight)).toMatchObject({ stage: "dispatched", batch_id: "batch-1" });
		expect(database.monitors.failure(inFlight)).toBeUndefined();
		expect(database.monitors.eventGet(unrelated)).toMatchObject({ stage: "admitted" });
		expect(database.monitors.slotExists(monitor.monitorId, slotAt(0))).toBe(false);
		expect(database.monitors.slotExists(monitor.monitorId, slotAt(60))).toBe(false);
		expect(database.monitors.slotExists(other.monitorId, slotAt(0))).toBe(true);
		// Nothing is left for a dispatcher to reject in the removed monitor's name.
		expect(
			database.monitors
				.eventsOpen()
				.map((row) => row.event_id)
				.sort(),
		).toEqual([inFlight, unrelated].sort());
		expect(registry.remove(monitor.monitorId)).toBe(false);
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("adds quarantine diagnostics to existing memory intents", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-migration-"));
	const path = join(directory, "gateway.db");
	try {
		const current = await Store.open(path);
		current.transaction((tx) =>
			current.memory.createIntent(tx, { id: "legacy-intent", kind: "daily_capture", payloadJson: "{}" }),
		);
		current.close();

		const legacy = new Database(path);
		legacy.exec(
			"DROP TABLE lane_reports; ALTER TABLE inbound_messages DROP COLUMN source; ALTER TABLE memory_intents DROP COLUMN quarantine_reason; ALTER TABLE memory_intents DROP COLUMN attempts; ALTER TABLE deliveries DROP COLUMN last_error; ALTER TABLE monitors DROP COLUMN publication_json; DELETE FROM schema_migrations WHERE version >= 23",
		);
		legacy.close();

		const migrated = await Store.open(path);
		expect(migrated.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(migrated.memory.rows()[0]).toMatchObject({
			id: "legacy-intent",
			state: "queued",
			attempts: 0,
			quarantine_reason: null,
		});
		migrated.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
test("/new discards platform input but preserves internal lane reports", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-"));
	try {
		const database = await Store.open(join(directory, "gateway.db"));
		const key = originKey(LOOPBACK_ORIGIN);
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "platform-before-new",
				originKey: key,
				originRefJson: JSON.stringify(LOOPBACK_ORIGIN),
				body: "platform message",
				receivedAt: "2026-09-01T00:00:00.000Z",
			}),
		);
		database.transaction((tx) =>
			database.inbox.enqueue(tx, {
				messageId: "lane-report-internal",
				originKey: key,
				originRefJson: JSON.stringify(LOOPBACK_ORIGIN),
				body: "internal report",
				receivedAt: "2026-09-01T00:00:01.000Z",
				source: "lane_report",
			}),
		);
		expect(database.transaction((tx) => database.inbox.discardBefore(tx, key, "2026-09-02T00:00:00.000Z"))).toEqual([
			"platform-before-new",
		]);
		expect(database.inbox.pendingOldest(key)).toMatchObject({
			message_id: "lane-report-internal",
			source: "lane_report",
			engagement_json: null,
			body: "internal report",
		});
		database.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("adds last_error to existing deliveries without touching their state (#171)", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-migration-"));
	const path = join(directory, "gateway.db");
	try {
		const current = await Store.open(path);
		current.transaction((tx) =>
			current.outbox.create(tx, {
				deliveryId: "legacy-delivery",
				turnId: "turn",
				originKey: "discord/channel/c",
				payloadJson: "{}",
			}),
		);
		const seeded = new Database(path);
		seeded.query("UPDATE deliveries SET attempts = 2 WHERE delivery_id = ?").run("legacy-delivery");
		seeded.close();
		const latest = current.schemaVersion;
		current.close();

		const legacy = new Database(path);
		legacy.exec(
			"ALTER TABLE deliveries DROP COLUMN last_error; ALTER TABLE monitors DROP COLUMN publication_json; DELETE FROM schema_migrations WHERE version >= 26",
		);
		legacy.close();

		const migrated = await Store.open(path);
		expect(migrated.schemaVersion).toBe(latest);
		expect(migrated.outbox.rows()[0]).toMatchObject({
			delivery_id: "legacy-delivery",
			state: "pending",
			attempts: 2,
			last_error: null,
		});
		migrated.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("schema 51 fences native continuous checkpoint state and preserves open events across versions", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-native-fence-"));
	const path = join(directory, "gateway.db");
	try {
		const database = await Store.open(path);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "native-fence",
			trigger: {
				kind: "script",
				command: ["poll"],
				intervalMs: 60_000,
				coverageCheckpoints: [{ source: "batch", from: "2030-12-01T00:00:00.000Z", to: "2030-12-01T01:00:00.000Z" }],
			},
			eventTypes: ["poll"],
			continuousCoverage: true,
		});
		const openEventId = crypto.randomUUID();
		database.transaction((tx) =>
			database.monitors.eventCreate(tx, {
				eventId: openEventId,
				monitorId: monitor.monitorId,
				eventType: "poll",
				payloadJson: JSON.stringify({
					stdout: "batch",
					coverage: { from: "2030-12-01T00:00:00.000Z", to: "2030-12-01T01:00:00.000Z" },
				}),
				firedAt: "2030-12-01T01:00:00.000Z",
			}),
		);
		expect(database.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		// The admitted base supports schema 50 and refuses newer versions.
		expect(database.schemaVersion).toBeGreaterThan(50);
		database.close();
		const baseView = new Database(path);
		expect(baseView.query("SELECT MAX(version) AS version FROM schema_migrations").get()).toEqual({
			version: LATEST_SCHEMA_VERSION,
		});
		// A schema-50 database carrying native checkpoint state still upgrades in place with its open event intact.
		baseView.exec("DELETE FROM schema_migrations WHERE version > 50");
		baseView.close();
		const migrated = await Store.open(path);
		try {
			expect(migrated.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(new MonitorRegistry(migrated).list().map((record) => record.monitorId)).toEqual([monitor.monitorId]);
			expect(migrated.monitors.eventGet(openEventId)?.stage).toBe("admitted");
		} finally {
			migrated.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("schema 57 is a marker-only fence for operator-retry provenance", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-"));
	const path = join(directory, "gateway.db");
	try {
		const store = await Store.open(path);
		expect(store.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		store.core.metaSet("monitor_operator_retry:event-1", "2030-01-01T00:00:00.000Z");
		store.close();
		const raw = new Database(path);
		expect(raw.query("SELECT 1 AS present FROM schema_migrations WHERE version = 55").get()).toEqual({ present: 1 });
		expect(raw.query("SELECT 1 AS present FROM schema_migrations WHERE version = 57").get()).toEqual({ present: 1 });
		expect(raw.query("SELECT 1 AS present FROM schema_migrations WHERE version = 56").get()).toEqual({ present: 1 });
		raw.exec("DELETE FROM schema_migrations WHERE version >= 57");
		raw.close();
		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(upgraded.core.metaGet("monitor_operator_retry:event-1")).toBe("2030-01-01T00:00:00.000Z");
		} finally {
			upgraded.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("schema 57 backfill preserves pointerless operator-retry provenance", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-pointerless-reset-"));
	const path = join(directory, "gateway.db");
	try {
		const eventId = crypto.randomUUID();
		const initial = await Store.open(path);
		try {
			const monitor = new MonitorRegistry(initial).add({
				name: "pointerless-reset",
				trigger: { kind: "cron", schedule: "35 * * * *", timezone: "UTC" },
				eventTypes: ["hourly.tick"],
			});
			initial.transaction((tx) => {
				initial.monitors.slotClaimWithEvent(tx, {
					monitorId: monitor.monitorId,
					slotAt: "2030-12-01T00:35:00.000Z",
					eventId,
					eventType: "hourly.tick",
					payloadJson: "{}",
				});
				initial.monitors.eventUpdate(tx, eventId, "failed");
				initial.monitors.eventIncrementAttempts(tx, eventId);
				initial.monitors.eventUpdate(tx, eventId, "failed_no_retry");
				initial.monitors.eventOperatorRetry(tx, eventId, Date.parse("2030-12-01T00:45:00.000Z"));
			});
		} finally {
			initial.close();
		}

		// Emulate a schema-55 base where the operator reset committed without a
		// saved-turn pointer and without the new retry-provenance marker.
		const legacy = new Database(path);
		legacy.exec(`
			DELETE FROM schema_migrations WHERE version > 55;
			DELETE FROM meta WHERE key = 'monitor_retry_budget_upgrade_v1';
			DELETE FROM meta WHERE key LIKE 'monitor_operator_retry:%';
		`);
		legacy.close();

		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(upgraded.core.metaGet("monitor_retry_budget_upgrade_v1")).toBe("1");
			expect(upgraded.core.metaGet(`monitor_operator_retry:${eventId}`)).toBe("2030-12-01T00:45:00.000Z");
			expect(upgraded.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
			const row = upgraded.monitors.eventGet(eventId);
			expect(row).toBeDefined();
			expect(row?.stage).toBe("failed");
			expect(row?.dispatch_attempts).toBe(0);
			expect(row && upgraded.monitors.scheduledRetrySlot(row)).toBeUndefined();
		} finally {
			upgraded.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("schema 57 backfill preserves interrupted pointerless retry after attempt increment", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-pointerless-increment-"));
	const path = join(directory, "gateway.db");
	try {
		const eventId = crypto.randomUUID();
		const initial = await Store.open(path);
		try {
			const monitor = new MonitorRegistry(initial).add({
				name: "pointerless-increment",
				trigger: { kind: "cron", schedule: "35 * * * *", timezone: "UTC" },
				eventTypes: ["hourly.tick"],
			});
			initial.transaction((tx) => {
				initial.monitors.slotClaimWithEvent(tx, {
					monitorId: monitor.monitorId,
					slotAt: "2030-12-01T00:35:00.000Z",
					eventId,
					eventType: "hourly.tick",
					payloadJson: "{}",
				});
				initial.monitors.eventUpdate(tx, eventId, "failed");
				initial.monitors.eventIncrementAttempts(tx, eventId);
				initial.monitors.eventUpdate(tx, eventId, "failed_no_retry");
				initial.monitors.eventOperatorRetry(tx, eventId, Date.parse("2030-12-01T00:45:00.000Z"));
			});
			// Base reconciliation incremented attempts in a separate transaction
			// and crashed before persisting the authoring-turn pointer.
			initial.transaction((tx) => initial.monitors.eventIncrementAttempts(tx, eventId));
		} finally {
			initial.close();
		}

		// Emulate the schema-55 base: no saved-turn pointer, attempt already
		// incremented, and neither retry-provenance marker persisted.
		const legacy = new Database(path);
		legacy.exec(`
			DELETE FROM schema_migrations WHERE version > 55;
			DELETE FROM meta WHERE key = 'monitor_retry_budget_upgrade_v1';
			DELETE FROM meta WHERE key LIKE 'monitor_operator_retry:%';
		`);
		legacy.close();

		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(upgraded.core.metaGet("monitor_retry_budget_upgrade_v1")).toBe("1");
			const row = upgraded.monitors.eventGet(eventId);
			expect(row).toBeDefined();
			expect(row?.stage).toBe("failed");
			expect(row?.dispatch_attempts).toBe(1);
			expect(upgraded.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
			expect(upgraded.core.metaGet(`monitor_operator_retry:${eventId}`)).toBe(row?.updated_at);
			expect(row && upgraded.monitors.scheduledRetrySlot(row)).toBeUndefined();
		} finally {
			upgraded.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("schema 57 commit is atomic with the retry-provenance backfill fence from dev schema 55", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-backfill-fence-"));
	const path = join(directory, "gateway.db");
	try {
		const eventId = crypto.randomUUID();
		const initial = await Store.open(path);
		try {
			const monitor = new MonitorRegistry(initial).add({
				name: "retry-provenance-fence",
				trigger: { kind: "cron", schedule: "35 * * * *", timezone: "UTC" },
				eventTypes: ["hourly.tick"],
			});
			initial.transaction((tx) => {
				initial.monitors.slotClaimWithEvent(tx, {
					monitorId: monitor.monitorId,
					slotAt: "2030-12-01T00:35:00.000Z",
					eventId,
					eventType: "hourly.tick",
					payloadJson: "{}",
				});
				initial.monitors.eventUpdate(tx, eventId, "failed");
				initial.monitors.eventIncrementAttempts(tx, eventId);
				initial.monitors.eventUpdate(tx, eventId, "failed_no_retry");
			});
			initial.core.metaSet(
				`monitor_authoring_turn:${eventId}`,
				JSON.stringify({ sessionId: "s1", opRef: "op", eventIds: [eventId] }),
			);
		} finally {
			initial.close();
		}

		// Simulate a dev schema-55 database (already carrying schema 55's recall
		// dedupe key) whose schema-57 upgrade is interrupted after the backfill
		// would have run but before the rollback fence commits.
		const interrupting = new Database(path);
		interrupting.exec(`
			DELETE FROM schema_migrations WHERE version >= 56;
			DELETE FROM meta WHERE key = 'monitor_retry_budget_upgrade_v1';
			DELETE FROM meta WHERE key LIKE 'monitor_operator_retry:%';
			CREATE TRIGGER interrupt_schema_57 BEFORE INSERT ON schema_migrations
			WHEN NEW.version = 57
			BEGIN SELECT RAISE(ABORT, 'interrupted before schema 57 fence'); END;
		`);
		interrupting.close();
		const atDev55 = new Database(path, { readonly: true });
		try {
			expect(atDev55.query("SELECT MAX(version) AS version FROM schema_migrations").get()).toEqual({ version: 55 });
			expect(atDev55.query("SELECT 1 AS present FROM schema_migrations WHERE version = 55").get()).toEqual({
				present: 1,
			});
			expect(atDev55.query("SELECT 1 AS present FROM schema_migrations WHERE version = 56").get()).toBeNull();
		} finally {
			atDev55.close();
		}
		await expect(Store.open(path)).rejects.toThrow("interrupted before schema 57 fence");

		const interrupted = new Database(path, { readonly: true });
		try {
			expect(interrupted.query("SELECT MAX(version) AS version FROM schema_migrations").get()).toEqual({ version: 56 });
			expect(
				interrupted.query("SELECT value FROM meta WHERE key = 'monitor_retry_budget_upgrade_v1'").get(),
			).toBeNull();
			expect(
				interrupted.query("SELECT value FROM meta WHERE key = ?").get(`monitor_operator_retry:${eventId}`),
			).toBeNull();
		} finally {
			interrupted.close();
		}

		// A pre-schema-57 binary can still start now and retry the event without
		// writing a per-event provenance marker.
		const baseRetryAt = "2030-12-01T01:00:00.000Z";
		const base = new Database(path);
		try {
			base.exec("DROP TRIGGER interrupt_schema_57");
			base
				.query("UPDATE monitor_events SET stage = 'failed', dispatch_attempts = 0, updated_at = ? WHERE event_id = ?")
				.run(baseRetryAt, eventId);
		} finally {
			base.close();
		}

		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(upgraded.core.metaGet("monitor_retry_budget_upgrade_v1")).toBe("1");
			expect(upgraded.core.metaGet(`monitor_operator_retry:${eventId}`)).toBe(baseRetryAt);
			const row = upgraded.monitors.eventGet(eventId);
			expect(row).toBeDefined();
			expect(row && upgraded.monitors.scheduledRetrySlot(row)).toBeUndefined();
		} finally {
			upgraded.close();
		}
		const migrated = new Database(path, { readonly: true });
		try {
			expect(
				migrated.query("SELECT version FROM schema_migrations WHERE version >= 55 ORDER BY version").values(),
			).toEqual([
				[55],
				[56],
				[57],
				[59],
				[60],
				[61],
				[62],
				[63],
				[64],
				[65],
				[66],
				[67],
				[68],
				[69],
				[70],
				[71],
				[72],
				[73],
				[74],
				[75],
				[76],
			]);
		} finally {
			migrated.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("refuses a database from a newer schema", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-"));
	const path = join(directory, "gateway.db");
	try {
		const raw = new Database(path);
		raw.exec(
			"CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL); INSERT INTO schema_migrations VALUES (99, 'now')",
		);
		raw.close();
		await expect(Store.open(path)).rejects.toMatchObject({
			code: "newer_schema",
		} satisfies Partial<DatabaseStartupError>);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("configures SQLite journal mode and changes an existing WAL database", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-journal-mode-"));
	try {
		const walPath = join(directory, "wal.db");
		const wal = await Store.open(walPath);
		const schemaVersion = wal.schemaVersion;
		expect(wal.core.getJournalMode()).toBe("wal");
		wal.close();

		const deletePath = join(directory, "delete.db");
		const deleteStore = await Store.open(deletePath, { journalMode: "DELETE" });
		expect(deleteStore.core.getJournalMode()).toBe("delete");
		deleteStore.close();

		for (const mode of ["TRUNCATE", "PERSIST"] as const) {
			const path = join(directory, `${mode.toLowerCase()}.db`);
			const store = await Store.open(path, { journalMode: mode });
			expect(store.core.getJournalMode()).toBe(mode.toLowerCase());
			store.close();
		}

		const reopened = await Store.open(walPath, { journalMode: "DELETE" });
		expect(reopened.schemaVersion).toBe(schemaVersion);
		expect(reopened.core.getJournalMode()).toBe("delete");
		reopened.close();

		await expect(Store.open(join(directory, "invalid.db"), { journalMode: "OFF" as never })).rejects.toThrow(
			/sqlite\.journalMode must be one of/,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("allows SQLite's intrinsic memory journal mode for an in-memory store", async () => {
	const store = await Store.open(":memory:");
	try {
		expect(store.core.getJournalMode()).toBe("memory");
	} finally {
		store.close();
	}
});

test("fresh database ends with auto_vacuum = 2 (INCREMENTAL)", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-auto-vacuum-"));
	const path = join(directory, "gateway.db");
	try {
		const database = await Store.open(path);
		database.close();
		const raw = new Database(path);
		const autoVacuum = raw.query<{ auto_vacuum: number }, []>("PRAGMA auto_vacuum").get()?.auto_vacuum ?? 0;
		raw.close();
		expect(autoVacuum).toBe(2);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("legacy database with auto_vacuum=0 is converted on open and gives its free pages back", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-legacy-vacuum-"));
	const path = join(directory, "gateway.db");
	try {
		const seeded = await Store.open(path);
		seeded.close();
		const legacy = new Database(path);
		// Model a pre-#678 file: no auto_vacuum, and a large table compacted away.
		legacy.exec("PRAGMA auto_vacuum = NONE; VACUUM;");
		legacy.exec("CREATE TABLE bloat (blob BLOB)");
		const insert = legacy.prepare("INSERT INTO bloat VALUES (randomblob(4096))");
		for (let index = 0; index < 2_000; index++) insert.run();
		legacy.exec("DROP TABLE bloat");
		const pragma = (name: string) => {
			const value = (legacy.query(`PRAGMA ${name}`).get() as Record<string, number>)[name];
			if (value === undefined) throw new Error(`missing pragma ${name}`);
			return value;
		};
		expect(pragma("auto_vacuum")).toBe(0);
		const pagesBefore = pragma("page_count");
		expect(pragma("freelist_count")).toBeGreaterThan(1_900);
		legacy.close();

		const store = await Store.open(path);
		expect(store.core.getFreelistCount()).toBe(0);
		expect(store.core.getPageCount()).toBeLessThan(pagesBefore - 1_900);
		store.close();
		const raw = new Database(path);
		expect((raw.query("PRAGMA auto_vacuum").get() as { auto_vacuum: number }).auto_vacuum).toBe(2);
		raw.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("legacy context floors survive vacuum and future inserts after deleted high rowids", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-context-vacuum-"));
	const path = join(directory, "gateway.db");
	const origin = "loopback/loopback/one";
	const emptyOrigin = "loopback/loopback/empty";
	const floorAt = "2026-10-26T00:00:00.000Z";
	try {
		const seed = await Store.open(path);
		seed.close();
		const legacy = new Database(path);
		legacy.exec(`
			PRAGMA auto_vacuum = NONE; VACUUM;
			DROP TABLE conversation_context;
			CREATE TABLE conversation_context (message_id TEXT PRIMARY KEY, origin_key TEXT NOT NULL, author_id TEXT, author_name TEXT, body TEXT NOT NULL, received_at TEXT NOT NULL, consumed_at TEXT);
			CREATE INDEX conversation_context_unread ON conversation_context (origin_key, consumed_at, received_at);
			CREATE INDEX conversation_context_retention ON conversation_context (consumed_at, received_at);
			ALTER TABLE monitors DROP COLUMN publication_json;
			DELETE FROM schema_migrations WHERE version >= 45;
		`);
		expect(
			legacy.query<{ version: number }, []>("SELECT MAX(version) AS version FROM schema_migrations").get()?.version,
		).toBe(44);
		legacy
			.query(
				"INSERT INTO conversation_context (rowid, message_id, origin_key, body, received_at) VALUES (?, ?, ?, ?, ?)",
			)
			.run(100, "before", origin, "old", floorAt);
		legacy
			.query(
				"INSERT INTO conversation_context (rowid, message_id, origin_key, body, received_at) VALUES (?, ?, ?, ?, ?)",
			)
			.run(101, "after", origin, "new", floorAt);
		legacy
			.query("INSERT INTO conversation_context_state (origin_key, floor_at, floor_row_id) VALUES (?, ?, ?)")
			.run(origin, floorAt, 100);
		legacy
			.query("INSERT INTO conversation_context_state (origin_key, floor_at, floor_row_id) VALUES (?, ?, ?)")
			.run(emptyOrigin, floorAt, 200);
		legacy.close();

		const store = await Store.open(path);
		try {
			expect(store.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(store.inbox.recentContext(origin, 10, floorAt).map((row) => row.id)).toEqual(["after"]);
			const window = store.transaction((tx) => store.inbox.contextWindow(tx, origin, "trigger", new Date(floorAt)));
			expect(window.selectedMessageIds).toEqual(["after"]);
			store.transaction((tx) =>
				store.inbox.contextRecord(tx, {
					messageId: "after-empty",
					originKey: emptyOrigin,
					body: "new",
					receivedAt: floorAt,
				}),
			);
			expect(store.inbox.recentContext(emptyOrigin, 10, floorAt).map((row) => row.id)).toEqual(["after-empty"]);
		} finally {
			store.close();
		}
		const reopened = await Store.open(path);
		try {
			expect(reopened.inbox.recentContext(origin, 10, floorAt).map((row) => row.id)).toEqual(["after"]);
			expect(reopened.inbox.recentContext(emptyOrigin, 10, floorAt).map((row) => row.id)).toEqual(["after-empty"]);
		} finally {
			reopened.close();
		}
		const migrated = new Database(path, { readonly: true });
		try {
			expect(
				migrated
					.query<{ count: number }, []>("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = 45")
					.get()?.count,
			).toBe(1);
			expect(
				migrated.query<{ name: string; pk: number }, []>("PRAGMA table_info(conversation_context)").all(),
			).toContainEqual(expect.objectContaining({ name: "context_row_id", pk: 1 }));
		} finally {
			migrated.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("failed auto-vacuum conversion warns instead of claiming success", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-vacuum-readonly-"));
	const path = join(directory, "gateway.db");
	const raw = new Database(path);
	raw.exec("CREATE TABLE data (value TEXT); INSERT INTO data VALUES ('legacy');");
	raw.close();
	const core = await StoreCore.openReadonly(path);
	const info = spyOn(console, "info").mockImplementation(() => {});
	const warn = spyOn(console, "warn").mockImplementation(() => {});
	try {
		core.enableAutoVacuum();
		expect(warn.mock.calls.some(([line]) => String(line).includes("store_auto_vacuum_conversion_failed"))).toBe(true);
		expect(info.mock.calls.some(([line]) => String(line).includes("store_auto_vacuum_enabled"))).toBe(false);
	} finally {
		info.mockRestore();
		warn.mockRestore();
		core.close();
		await rm(directory, { recursive: true, force: true });
	}
});

/** Leaves `freePages` pages on the freelist of an INCREMENTAL store, with `livePages` of data kept. */
function fragment(store: Store, livePages: number, freePages: number): void {
	store.core.metaSet("vacuum-test-live", "x".repeat(livePages * 4_000));
	store.core.metaSet("vacuum-test-free", "x".repeat(freePages * 4_000));
	store.core.metaDelete("vacuum-test-free");
}

test("maintain() reclaims at most 4096 free pages per call while the freelist is above 25%", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-maintain-"));
	try {
		const store = await Store.open(join(directory, "gateway.db"));
		fragment(store, 0, 6_000);
		const before = store.core.getFreelistCount();
		expect(before).toBeGreaterThan(5_000);
		expect(before / store.core.getPageCount()).toBeGreaterThan(0.25);
		store.core.maintain();
		// `optimize` in the same pass may move a page or two; the vacuum step itself is bounded.
		const reclaimed = before - store.core.getFreelistCount();
		expect(reclaimed).toBeGreaterThanOrEqual(4_090);
		expect(reclaimed).toBeLessThanOrEqual(4_100);
		store.core.maintain();
		expect(store.core.getFreelistCount()).toBe(0);
		store.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("maintain() leaves a freelist at or below 25% alone", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-db-maintain-no-op-"));
	try {
		const store = await Store.open(join(directory, "gateway.db"));
		fragment(store, 4_000, 500);
		const before = store.core.getFreelistCount();
		expect(before).toBeGreaterThan(400);
		expect(before / store.core.getPageCount()).toBeLessThanOrEqual(0.25);
		store.core.maintain();
		expect(Math.abs(store.core.getFreelistCount() - before)).toBeLessThanOrEqual(2);
		store.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
