import type { Database, SQLQueryBindings } from "bun:sqlite";
import { isSilentOutput, type OriginRef, originKey, validateOriginRef } from "@gajae-gateway/protocol";
import {
	LANE_JOB_SCHEMA_VERSION,
	type LaneJobRecord,
	parseLaneJobRecord,
	retainedReportReason,
} from "@gajae-gateway/subsession";
import { DatabaseStartupError } from "./errors";
import { JOURNAL_PROJECTIONS, type JournalEntity, journalSnapshotSql } from "./groups/journal";
import type { WorkAttemptRuntime, WorkParent } from "./groups/work";
import {
	collectKnownLaneReportSources,
	laneJobDatabaseId,
	laneReportOwner,
	validateWorkRuntime,
	workAssert,
	workAttemptReportId,
} from "./groups/work";
import { activeQuarantineSql } from "./quarantine-provenance";

export type MigrationStatement<T> = Omit<ReturnType<Database["query"]>, "all" | "get"> & {
	all(...params: SQLQueryBindings[]): T[];
	get(...params: SQLQueryBindings[]): T | null;
};
export const LATEST_SCHEMA_VERSION = 76;

type RetainedLaneReport = NonNullable<LaneJobRecord["retainedReports"]>[number];

function validatedRetainedOwner(candidate: unknown): RetainedLaneReport["owner"] {
	if (candidate === null || candidate === undefined) return null;
	try {
		return laneReportOwner({ owner_json: JSON.stringify(candidate) });
	} catch {
		return null;
	}
}

function retainedOwnerFromLaneReportJson(raw: string | null): RetainedLaneReport["owner"] {
	try {
		return laneReportOwner({ owner_json: raw });
	} catch {
		return null;
	}
}

function retainedOwnerFromRuntimeJson(raw: string): RetainedLaneReport["owner"] {
	try {
		const runtime = JSON.parse(raw) as {
			readonly authorizationOwner?: unknown;
			readonly parent?: WorkParent | null;
		};
		if (runtime.authorizationOwner !== undefined) return validatedRetainedOwner(runtime.authorizationOwner);
		const parent = runtime.parent;
		if (!parent) return null;
		if (parent.kind === "persona" && typeof parent.originKey === "string")
			return validatedRetainedOwner({ kind: "persona", originKey: parent.originKey });
		if (parent.kind === "lane" && typeof parent.name === "string")
			return validatedRetainedOwner({
				kind: "lane",
				name: parent.name,
				rootOriginKey: typeof parent.root?.originKey === "string" ? parent.root.originKey : null,
			});
		return null;
	} catch {
		return null;
	}
}

/** Promote legacy undeliverable reports and no_target holds outside bounded hold history. */
function promoteLegacyLaneReports(host: MigrationHost): void {
	const tableExists = (name: string) =>
		Boolean(
			host.database.statement("SELECT 1 AS present FROM sqlite_master WHERE type = 'table' AND name = ?").get(name),
		);
	const columnsOf = (table: string) =>
		new Set(
			host.database
				.statement<{ name: string }>(`PRAGMA table_info(${table})`)
				.all()
				.map((column) => column.name),
		);
	const hasLaneReports = tableExists("lane_reports");
	const laneReportColumns = hasLaneReports ? columnsOf("lane_reports") : new Set<string>();
	const hasLegacyLaneReports =
		hasLaneReports &&
		["report_id", "child_name", "child_op_ref", "body", "created_at", "state"].every((name) =>
			laneReportColumns.has(name),
		);
	const hasLaneJobs = tableExists("lane_jobs");
	const laneJobColumns = hasLaneJobs ? columnsOf("lane_jobs") : new Set<string>();
	const hasLaneJobRecords = hasLaneJobs && ["job_id", "record_json"].every((name) => laneJobColumns.has(name));
	const hasAttemptRuntime = tableExists("work_attempt_runtime");
	const hasAttemptRuntimeRecords = hasAttemptRuntime && columnsOf("work_attempt_runtime").has("record_json");
	const hasQuarantine = tableExists("broker_quarantine");
	const hasQuarantineRows =
		hasQuarantine && ["kind", "subject_id"].every((name) => columnsOf("broker_quarantine").has(name));
	const hasJournal = tableExists("work_journal");
	const hasJournalRows =
		hasJournal &&
		["entity", "entity_key", "event_type", "row_json", "recorded_at"].every((name) =>
			columnsOf("work_journal").has(name),
		);
	const hasOwnerJson = laneReportColumns.has("owner_json");
	const undeliverable = hasLegacyLaneReports
		? host.database
				.statement<{
					report_id: string;
					child_name: string;
					child_op_ref: string;
					body: string;
					created_at: string;
					owner_json: string | null;
				}>(
					`SELECT report_id, child_name, child_op_ref, body, created_at, ${hasOwnerJson ? "owner_json" : "NULL AS owner_json"} FROM lane_reports WHERE state = 'undeliverable' ORDER BY report_id`,
				)
				.all()
		: [];
	const byJob = new Map<string, typeof undeliverable>();
	for (const row of undeliverable) {
		const jobId = laneJobDatabaseId(row.child_name);
		const rows = byJob.get(jobId) ?? [];
		rows.push(row);
		byJob.set(jobId, rows);
	}
	const attemptStmt = hasAttemptRuntimeRecords
		? host.database.statement<{ record_json: string }>("SELECT record_json FROM work_attempt_runtime WHERE op_ref = ?")
		: undefined;
	const quarantineStmt = hasQuarantineRows
		? host.database.statement<{ present: number }>(
				"SELECT 1 AS present FROM broker_quarantine WHERE kind = 'work' AND subject_id = ?",
			)
		: undefined;
	const updateStmt = hasLaneJobRecords
		? host.database.statement("UPDATE lane_jobs SET record_json = ? WHERE job_id = ?")
		: undefined;
	const journalStmt =
		hasJournalRows &&
		hasLaneJobRecords &&
		JOURNAL_PROJECTIONS.lane_job.columns.every((name) => laneJobColumns.has(name))
			? host.database.statement(
					`INSERT INTO work_journal (entity, entity_key, event_type, row_json, recorded_at)
					 SELECT 'lane_job', ?, 'baseline', ${journalSnapshotSql("lane_job")}, ? FROM lane_jobs WHERE job_id = ?`,
				)
			: undefined;
	const jobs = hasLaneJobRecords
		? host.database
				.statement<{ job_id: string; record_json: string }>("SELECT job_id, record_json FROM lane_jobs ORDER BY job_id")
				.all()
		: [];
	for (const row of jobs) {
		let record: LaneJobRecord;
		let storedVersion: unknown;
		try {
			storedVersion = (JSON.parse(row.record_json) as { schemaVersion?: unknown }).schemaVersion;
			record = parseLaneJobRecord(row.record_json);
		} catch {
			// Leave historical/corrupt JSON untouched; the sweep guard keeps its lane_reports.
			continue;
		}
		const reports = new Map<string, RetainedLaneReport>();
		for (const report of record.retainedReports ?? []) reports.set(report.id, report);
		let changed = false;
		for (const event of record.holdEvents ?? []) {
			if (event.routing !== "no_target" || reports.has(event.id)) continue;
			reports.set(event.id, {
				id: event.id,
				opRef: event.opRef ?? `hold-${event.id.slice(12)}`,
				at: event.at,
				body: event.body,
				owner: event.owner,
				reason: retainedReportReason(event.owner, event.routingFailure),
				state: "retained",
			});
			changed = true;
		}
		for (const legacy of byJob.get(row.job_id) ?? []) {
			const rowOwner = retainedOwnerFromLaneReportJson(legacy.owner_json);
			const existing = reports.get(legacy.report_id);
			if (existing) {
				if (existing.owner === null && rowOwner !== null) {
					reports.set(existing.id, { ...existing, owner: rowOwner });
					changed = true;
				}
				continue;
			}
			const hold = record.holdEvents?.find((event) => event.id === legacy.report_id);
			const knownOwner = hold?.owner ?? rowOwner;
			const runtime = knownOwner === null ? attemptStmt?.get(legacy.child_op_ref) : undefined;
			reports.set(legacy.report_id, {
				id: legacy.report_id,
				opRef: legacy.child_op_ref,
				at: legacy.created_at,
				body: legacy.body,
				owner: knownOwner ?? (runtime ? retainedOwnerFromRuntimeJson(runtime.record_json) : null),
				reason: "unavailable_root",
				state: "retained",
			});
			changed = true;
		}
		if (!changed && !(reports.size > 0 && storedVersion !== LANE_JOB_SCHEMA_VERSION)) continue;
		if (quarantineStmt?.get(row.job_id)) continue;
		let serialized: string;
		try {
			serialized = JSON.stringify(
				parseLaneJobRecord(
					JSON.stringify({
						...record,
						schemaVersion: LANE_JOB_SCHEMA_VERSION,
						retainedReports: [...reports.values()],
					}),
				),
			);
		} catch {
			continue;
		}
		updateStmt?.run(serialized, row.job_id);
		journalStmt?.run(row.job_id, new Date().toISOString(), row.job_id);
	}
}

export interface MigrationHost {
	readonly database: {
		statement<T = unknown>(sql: string): MigrationStatement<T>;
		execute(sql: string): void;
	};
	readonly schemaVersion: number;
	readonly instanceId: string;
	withTransaction(operation: () => void): void;
	assertNotQuarantined(kind: string, id: string): void;
}

/** Issue #930 change-only policy schema; idempotent so the merged v47 collision heals too. */
function ensureChangeOnlySchema(host: MigrationHost): void {
	const columns = new Set(
		host.database
			.statement<{ name: string }>("PRAGMA table_info(monitors)")
			.all()
			.map((row) => row.name),
	);
	if (!columns.has("change_only_policy")) {
		host.database.execute("ALTER TABLE monitors ADD COLUMN change_only_policy INTEGER NOT NULL DEFAULT 0");
	}
	host.database.execute(`
		CREATE TABLE IF NOT EXISTS monitor_delivered_facts (
			monitor_id TEXT NOT NULL,
			origin_key TEXT NOT NULL,
			fact_key TEXT NOT NULL,
			revision TEXT NOT NULL,
			admission INTEGER NOT NULL,
			PRIMARY KEY(monitor_id, origin_key, fact_key),
			FOREIGN KEY(monitor_id) REFERENCES monitors(monitor_id)
		);
		CREATE INDEX IF NOT EXISTS monitor_fact_history ON monitor_delivered_facts(monitor_id, admission);
		CREATE TABLE IF NOT EXISTS monitor_fact_reservations (
			admission INTEGER PRIMARY KEY AUTOINCREMENT,
			monitor_id TEXT NOT NULL REFERENCES monitors(monitor_id),
			origin_key TEXT NOT NULL,
			fact_key TEXT NOT NULL,
			revision TEXT NOT NULL,
			delivery_id TEXT NOT NULL REFERENCES deliveries(delivery_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
			UNIQUE(monitor_id, origin_key, fact_key, revision)
		);
		CREATE INDEX IF NOT EXISTS monitor_fact_delivery ON monitor_fact_reservations(delivery_id);
	`);
}

/** Preserve pre-upgrade operator retry budgets once, before scheduled expiry. */
function backfillMonitorRetryProvenance(host: MigrationHost): void {
	// Before scheduled expiry, an operator reset left no durable distinction
	// from an ordinary retry, even after attempts incremented again. Preserve
	// those outstanding budgets once, not on every restart. An operator reset
	// committed before dispatch persisted its turn pointer also leaves a
	// linked scheduled slot with stage failed and no saved-turn pointer, either
	// at attempts=0 or after reconciliation incremented attempts and crashed
	// before saving the pointer. That post-increment state cannot be
	// distinguished from an ordinary legacy retry, so every linked pointerless
	// failed slot preserves its pre-upgrade budget before the one-time fence.
	// Untouched v11 slots predate operator resets; unlinked legacy slots no
	// longer qualify for next-slot expiry without an atomic claim.
	host.database.execute(`
		INSERT OR IGNORE INTO meta (key, value)
		SELECT 'monitor_operator_retry:' || e.event_id, e.updated_at
		FROM monitor_events e JOIN meta p ON p.key = 'monitor_authoring_turn:' || e.event_id
		WHERE e.stage IN ('failed', 'dispatched', 'batched', 'admitted')
			AND EXISTS (SELECT 1 FROM monitor_slots s WHERE s.monitor_id = e.monitor_id
				AND s.slot_at IN (e.fired_at, CASE WHEN json_valid(e.payload_json) THEN json_extract(e.payload_json, '$.at') END)
				AND (s.event_id = e.event_id OR (s.event_id IS NULL
					AND e.updated_at >= (SELECT applied_at FROM schema_migrations WHERE version = 12))));
		INSERT OR IGNORE INTO meta (key, value)
		SELECT 'monitor_operator_retry:' || e.event_id, e.updated_at
		FROM monitor_events e
		WHERE e.stage = 'failed'
			AND NOT EXISTS (SELECT 1 FROM meta p WHERE p.key = 'monitor_authoring_turn:' || e.event_id)
			AND EXISTS (SELECT 1 FROM monitor_slots s WHERE s.monitor_id = e.monitor_id
				AND s.slot_at IN (e.fired_at, CASE WHEN json_valid(e.payload_json) THEN json_extract(e.payload_json, '$.at') END)
				AND s.event_id = e.event_id);
		INSERT OR IGNORE INTO meta (key, value) VALUES ('monitor_retry_budget_upgrade_v1', '1');
	`);
}

function monitorRetryProvenanceBackfillNeeded(host: MigrationHost): boolean {
	return (
		!host.database.statement("SELECT 1 FROM meta WHERE key = 'monitor_retry_budget_upgrade_v1'").get() &&
		Boolean(host.database.statement("SELECT 1 FROM monitor_slots LIMIT 1").get())
	);
}

/**
 * Retry-budget provenance schema; idempotent so databases upgrading through v64
 * (including schema-62 and schema-63 sources, and partially applied schemas)
 * get the same columns and legacy failure attribution as databases that ran v61.
 */
function ensureMonitorRetryBudgetSchema(host: MigrationHost): void {
	const tables = new Set(
		host.database
			.statement<{ name: string }>("SELECT name FROM sqlite_master WHERE type = 'table'")
			.all()
			.map((row) => row.name),
	);
	if (
		tables.has("meta") &&
		tables.has("monitor_slots") &&
		tables.has("monitor_events") &&
		monitorRetryProvenanceBackfillNeeded(host)
	)
		backfillMonitorRetryProvenance(host);
	const columns = tables.has("monitor_events")
		? new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitor_events)")
					.all()
					.map((row) => row.name),
			)
		: new Set<string>();
	// Operator retry starts a fresh dispatch budget. Track its generation on the
	// event and stamp each failure row with the generation it consumed, so
	// upgrade compensation never attributes a pre-retry shutdown row to the
	// current budget. Legacy failure rows keep NULL (unknown provenance) unless
	// the initial budget is established by the absence of operator-retry
	// provenance, or a timestamped operator-retry marker provably precedes the
	// shutdown row (strictly later `failed_at`). Ties and invalid timestamps
	// stay ambiguous and uncredited.
	if (tables.has("monitor_events") && !columns.has("retry_budget_generation"))
		host.database.execute("ALTER TABLE monitor_events ADD COLUMN retry_budget_generation INTEGER NOT NULL DEFAULT 0");
	const failureColumns = tables.has("monitor_failures")
		? new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitor_failures)")
					.all()
					.map((row) => row.name),
			)
		: new Set<string>();
	if (tables.has("monitor_failures") && !failureColumns.has("retry_budget_generation"))
		host.database.execute("ALTER TABLE monitor_failures ADD COLUMN retry_budget_generation INTEGER");
	if (failureColumns.has("code") && tables.has("monitor_events") && tables.has("meta")) {
		host.database.execute(`
			UPDATE monitor_failures
			SET retry_budget_generation = 0
			WHERE retry_budget_generation IS NULL
				AND code = 'gateway_shutdown'
				AND EXISTS (
					SELECT 1 FROM monitor_events e
					WHERE e.event_id = monitor_failures.event_id
						AND e.retry_budget_generation = 0
						AND (
							NOT EXISTS (
								SELECT 1 FROM meta m WHERE m.key = 'monitor_operator_retry:' || e.event_id
							)
							OR EXISTS (
								SELECT 1 FROM meta m
								WHERE m.key = 'monitor_operator_retry:' || e.event_id
									AND unixepoch(m.value, 'subsec') IS NOT NULL
									AND unixepoch(monitor_failures.failed_at, 'subsec') IS NOT NULL
									AND unixepoch(monitor_failures.failed_at, 'subsec') > unixepoch(m.value, 'subsec')
							)
						)
				)
		`);
	}
}

/** Detect whether a schema-64/65 database still lacks required retry-budget effects. */
function monitorRetryBudgetSchemaNeedsRepair(host: MigrationHost): boolean {
	const tables = new Set(
		host.database
			.statement<{ name: string }>("SELECT name FROM sqlite_master WHERE type = 'table'")
			.all()
			.map((row) => row.name),
	);
	let eventColumns: Set<string> | undefined;
	if (tables.has("monitor_events")) {
		eventColumns = new Set(
			host.database
				.statement<{ name: string }>("PRAGMA table_info(monitor_events)")
				.all()
				.map((row) => row.name),
		);
		if (!eventColumns.has("retry_budget_generation")) return true;
	}
	let failureColumns: Set<string> | undefined;
	if (tables.has("monitor_failures")) {
		failureColumns = new Set(
			host.database
				.statement<{ name: string }>("PRAGMA table_info(monitor_failures)")
				.all()
				.map((row) => row.name),
		);
		if (!failureColumns.has("retry_budget_generation")) return true;
	}
	if (
		tables.has("meta") &&
		tables.has("monitor_slots") &&
		tables.has("monitor_events") &&
		monitorRetryProvenanceBackfillNeeded(host)
	)
		return true;
	if (
		tables.has("monitor_events") &&
		tables.has("monitor_failures") &&
		tables.has("meta") &&
		eventColumns?.has("retry_budget_generation") &&
		failureColumns?.has("code")
	) {
		const eligible = host.database
			.statement(
				`SELECT 1 FROM monitor_failures
				WHERE retry_budget_generation IS NULL
					AND code = 'gateway_shutdown'
					AND EXISTS (
						SELECT 1 FROM monitor_events e
						WHERE e.event_id = monitor_failures.event_id
							AND e.retry_budget_generation = 0
							AND (
								NOT EXISTS (
									SELECT 1 FROM meta m WHERE m.key = 'monitor_operator_retry:' || e.event_id
								)
								OR EXISTS (
									SELECT 1 FROM meta m
									WHERE m.key = 'monitor_operator_retry:' || e.event_id
										AND unixepoch(m.value, 'subsec') IS NOT NULL
										AND unixepoch(monitor_failures.failed_at, 'subsec') IS NOT NULL
										AND unixepoch(monitor_failures.failed_at, 'subsec') > unixepoch(m.value, 'subsec')
								)
							)
					)
				LIMIT 1`,
			)
			.get();
		if (eligible) return true;
	}
	return false;
}

/** Durable event-linked first-attempt bind observations; schema 66 applied_at marks coverage start. */
function ensureMonitorFirstAttemptBindObservations(host: MigrationHost): void {
	host.database.execute(`
		CREATE TABLE IF NOT EXISTS monitor_first_attempt_bind_observations (
			event_id TEXT PRIMARY KEY,
			observed_at TEXT NOT NULL,
			operation TEXT NOT NULL,
			cli_subcommand TEXT NOT NULL
		);
	`);
}

/** Late-answer recall dedupe schema; idempotent so the merged v55 collision heals too. */
function ensureRecallDedupeSchema(host: MigrationHost): void {
	// Minimal fixtures can reach v55 without the v3 recall table. Production
	// databases that already have it keep their rows and gain the column below.
	host.database.execute(
		"CREATE TABLE IF NOT EXISTS recall_snippets (id INTEGER PRIMARY KEY AUTOINCREMENT, origin_key TEXT NOT NULL, origin_ref_json TEXT NOT NULL, text TEXT NOT NULL, at TEXT NOT NULL, dedupe_key TEXT)",
	);
	const recallColumns = new Set(
		host.database
			.statement<{ name: string }>("PRAGMA table_info(recall_snippets)")
			.all()
			.map((row) => row.name),
	);
	if (!recallColumns.has("dedupe_key")) host.database.execute("ALTER TABLE recall_snippets ADD COLUMN dedupe_key TEXT");
	host.database.execute(
		"CREATE UNIQUE INDEX IF NOT EXISTS recall_snippets_dedupe_key ON recall_snippets(origin_key, dedupe_key) WHERE dedupe_key IS NOT NULL",
	);
}

export function runMigrations(host: MigrationHost): void {
	// schema_migrations and broker_authority tables are created in open() before this method is called.
	const current = host.schemaVersion;
	if (current > LATEST_SCHEMA_VERSION) {
		throw new DatabaseStartupError(
			"newer_schema",
			`database schema ${current} is newer than supported schema ${LATEST_SCHEMA_VERSION}`,
		);
	}
	if (current < 1) {
		host.withTransaction(() => {
			host.database.execute(
				"CREATE TABLE sessions (origin_key TEXT PRIMARY KEY, gjc_session_id TEXT NOT NULL, created_at TEXT NOT NULL)",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(1, new Date().toISOString());
		});
	}
	if (current < 2) {
		host.withTransaction(() => {
			host.database.execute(
				"CREATE TABLE deliveries (delivery_id TEXT PRIMARY KEY, turn_id TEXT NOT NULL, origin_key TEXT NOT NULL, payload_json TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('pending','inflight','confirmed','failed_ambiguous','expired')), attempts INTEGER NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(2, new Date().toISOString());
		});
	}

	if (current < 3) {
		host.withTransaction(() => {
			host.database.execute(
				"ALTER TABLE sessions ADD COLUMN epoch INTEGER NOT NULL DEFAULT 0; ALTER TABLE sessions ADD COLUMN last_activity_at TEXT; ALTER TABLE sessions ADD COLUMN origin_ref_json TEXT; CREATE TABLE recall_snippets (id INTEGER PRIMARY KEY AUTOINCREMENT, origin_key TEXT NOT NULL, origin_ref_json TEXT NOT NULL, text TEXT NOT NULL, at TEXT NOT NULL)",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(3, new Date().toISOString());
		});
	}

	if (current < 4) {
		host.withTransaction(() => {
			host.database.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)");
			host.database.statement("INSERT INTO meta (key, value) VALUES ('instance_id', ?)").run(crypto.randomUUID());
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(4, new Date().toISOString());
		});
	}
	if (current < 5) {
		host.withTransaction(() => {
			host.database.execute(
				"CREATE TABLE memory_intents (id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload_json TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('queued','written','committed','receipted','quarantined')), created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(5, new Date().toISOString());
		});
	}
	if (current < 6) {
		host.withTransaction(() => {
			host.database.execute(
				"CREATE TABLE monitors (monitor_id TEXT PRIMARY KEY, name TEXT NOT NULL, trigger_json TEXT NOT NULL, event_types_json TEXT NOT NULL, burst_policy TEXT NOT NULL, channel_target_json TEXT, enabled INTEGER NOT NULL, created_at TEXT NOT NULL); CREATE TABLE monitor_events (event_id TEXT PRIMARY KEY, monitor_id TEXT NOT NULL, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, fired_at TEXT NOT NULL, stage TEXT NOT NULL CHECK(stage IN ('admitted','batched','dispatched','authored','delivered','failed')), batch_id TEXT, updated_at TEXT NOT NULL); CREATE TABLE authored_outputs (event_id TEXT PRIMARY KEY, output_text TEXT NOT NULL, authored_at TEXT NOT NULL)",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(6, new Date().toISOString());
		});
	}
	if (current < 7) {
		host.withTransaction(() => {
			// Inbound messages must be durable before dispatch: a message arriving while a turn is
			// in flight was previously processed transiently and lost outright.
			host.database.execute(
				"CREATE TABLE inbound_messages (message_id TEXT PRIMARY KEY, origin_key TEXT NOT NULL, origin_ref_json TEXT NOT NULL, body TEXT NOT NULL, engagement_json TEXT, state TEXT NOT NULL CHECK(state IN ('pending','processing','done')), received_at TEXT NOT NULL); CREATE INDEX inbound_messages_claim ON inbound_messages (origin_key, state, received_at)",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(7, new Date().toISOString());
		});
	}
	if (current < 8) {
		host.withTransaction(() => {
			// Declined messages are still context, never commands: every inbound platform
			// message lands here so an engaged turn can read the unread diff since the
			// persona's last reply in that conversation.
			host.database.execute(
				"CREATE TABLE conversation_context (message_id TEXT PRIMARY KEY, origin_key TEXT NOT NULL, author_id TEXT, author_name TEXT, body TEXT NOT NULL, received_at TEXT NOT NULL, consumed_at TEXT); CREATE INDEX conversation_context_unread ON conversation_context (origin_key, consumed_at, received_at)",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(8, new Date().toISOString());
		});
	}
	if (current < 9) {
		host.withTransaction(() => {
			// v9 retained an observational monitor turn count. Persistent SDK sessions
			// now rely on native compaction; no gateway turn ceiling consumes this column.
			host.database.execute("ALTER TABLE sessions ADD COLUMN turn_count INTEGER NOT NULL DEFAULT 0");
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(9, new Date().toISOString());
		});
	}
	if (current < 10) {
		host.withTransaction(() => {
			// Issue #10: durable lane jobs. One row per job; the record JSON is the
			// fail-closed authority (schema-validated on read by @gajae-gateway/subsession),
			// while the status column stays a plain indexed projection for operators.
			host.database.execute(
				"CREATE TABLE lane_jobs (job_id TEXT PRIMARY KEY, lane_key TEXT NOT NULL UNIQUE, branch TEXT NOT NULL, worktree_path TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('running','attempt_ended','awaiting_operator','stalled','done','aborted')), record_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(10, new Date().toISOString());
		});
	}
	if (current < 11) {
		host.withTransaction(() => {
			// Monitor recovery (issue #29): extend the monitor event state contract,
			// preserve every legacy row, and add bounded operator evidence/slot tables.
			// Existing schema-10 lane_jobs deployments reach this step without loss.
			host.database.execute(
				`CREATE TABLE monitor_events_new (event_id TEXT PRIMARY KEY, monitor_id TEXT NOT NULL, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, fired_at TEXT NOT NULL, stage TEXT NOT NULL CHECK(stage IN ('admitted','batched','dispatched','authored','delivered','authored_no_delivery','failed','failed_no_retry')), batch_id TEXT, dispatch_attempts INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL);
INSERT INTO monitor_events_new (event_id, monitor_id, event_type, payload_json, fired_at, stage, batch_id, dispatch_attempts, updated_at) SELECT event_id, monitor_id, event_type, payload_json, fired_at, stage, batch_id, 0, updated_at FROM monitor_events;
DROP TABLE monitor_events;
ALTER TABLE monitor_events_new RENAME TO monitor_events;
CREATE TABLE monitor_failures (id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL, code TEXT NOT NULL, detail TEXT NOT NULL, failed_at TEXT NOT NULL);
CREATE INDEX monitor_failures_event ON monitor_failures (event_id, failed_at);
CREATE TABLE monitor_slots (monitor_id TEXT NOT NULL, slot_at TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY (monitor_id, slot_at));`,
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(11, new Date().toISOString());
		});
	}
	if (current < 12) {
		host.withTransaction(() => {
			// Durable dispatch ownership and atomic scheduled-slot admission.
			host.database.execute(
				`CREATE TABLE dispatch_leases (event_id TEXT PRIMARY KEY, owner TEXT NOT NULL, lease_id TEXT NOT NULL, acquired_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE INDEX dispatch_leases_expiry ON dispatch_leases (expires_at);
ALTER TABLE monitor_slots ADD COLUMN event_id TEXT;`,
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(12, new Date().toISOString());
		});
	}
	if (current < 13) {
		host.withTransaction(() => {
			// Issue #35: durable reset floors plus aggregate-only omission evidence.
			// Existing context rows remain intact and unread until the bounded policy
			// classifies them; lane jobs, monitor tables, and meta counters are untouched.
			host.database.execute(
				"CREATE TABLE IF NOT EXISTS conversation_context_state (origin_key TEXT PRIMARY KEY, floor_at TEXT, floor_row_id INTEGER NOT NULL DEFAULT 0, expired_count INTEGER NOT NULL DEFAULT 0, truncated_count INTEGER NOT NULL DEFAULT 0, omitted_oldest_at TEXT, omitted_newest_at TEXT, last_omitted_at TEXT, pending_expired_count INTEGER NOT NULL DEFAULT 0, pending_truncated_count INTEGER NOT NULL DEFAULT 0, pending_omitted_oldest_at TEXT, pending_omitted_newest_at TEXT, omission_revision INTEGER NOT NULL DEFAULT 0)",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(13, new Date().toISOString());
		});
	}
	if (current < 14) {
		host.withTransaction(() => {
			// Issue #37: durable once-per-origin-epoch bootstrap projection. Pending
			// state is the monotonic inequality epoch > last_bootstrapped_epoch, so
			// every existing and newly bumped epoch starts pending without a second
			// state machine that can drift from sessions. Bodies are never persisted.
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(sessions)")
					.all()
					.map((row) => row.name),
			);
			const additions = [
				["last_bootstrapped_epoch", "INTEGER NOT NULL DEFAULT -1"],
				["bootstrap_applied_at", "TEXT"],
				["bootstrap_sections_json", "TEXT NOT NULL DEFAULT '[]'"],
				["bootstrap_byte_count", "INTEGER NOT NULL DEFAULT 0"],
				["bootstrap_truncated", "INTEGER NOT NULL DEFAULT 0 CHECK(bootstrap_truncated IN (0,1))"],
				["bootstrap_diagnostics_json", "TEXT NOT NULL DEFAULT '[]'"],
			] as const;
			for (const [name, declaration] of additions)
				if (!columns.has(name)) host.database.execute(`ALTER TABLE sessions ADD COLUMN ${name} ${declaration}`);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(14, new Date().toISOString());
		});
	}
	if (current < 15) {
		host.withTransaction(() => {
			// Per-monitor authoring instruction. Nullable additive column: every
			// existing monitor keeps firing with no instruction and the authoring
			// prompt falls back to the built-in maintenance guidance.
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitors)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("instruction")) host.database.execute("ALTER TABLE monitors ADD COLUMN instruction TEXT");
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(15, new Date().toISOString());
		});
	}
	if (current < 16) {
		host.withTransaction(() => {
			// Issue #20: per-conversation model override. This lives beside session
			// state rather than in config.json, because config is the owner's file
			// (a slash command must not race their editor).
			host.database.execute(
				"CREATE TABLE IF NOT EXISTS conversation_model (origin_key TEXT PRIMARY KEY, selection_json TEXT NOT NULL, set_by TEXT, updated_at TEXT NOT NULL)",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(16, new Date().toISOString());
		});
	}
	if (current < 17) {
		host.withTransaction(() => {
			// Issue #92: lifecycle state and its durable session/cursor binding are
			// additive. Do not rewrite the legacy state column or its v16 CHECK.
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(inbound_messages)")
					.all()
					.map((row) => row.name),
			);
			const additions = [
				["batch_key", "TEXT"],
				["batch_role", "TEXT CHECK(batch_role IS NULL OR batch_role IN ('trigger', 'member', 'steer'))"],
				["batch_epoch", "INTEGER"],
				["batch_state", "TEXT CHECK(batch_state IS NULL OR batch_state IN ('settled', 'accepted', 'done'))"],
				["attributed_op_ref", "TEXT"],
				["accepted_at", "TEXT"],
				["bound_session_id", "TEXT"],
			] as const;
			for (const [name, declaration] of additions)
				if (!columns.has(name)) host.database.execute(`ALTER TABLE inbound_messages ADD COLUMN ${name} ${declaration}`);
			host.database.execute(
				"CREATE UNIQUE INDEX IF NOT EXISTS inbound_messages_nonterminal_trigger ON inbound_messages (origin_key, batch_epoch) WHERE batch_role = 'trigger' AND batch_state IN ('settled', 'accepted')",
			);
			host.database.execute(
				"CREATE TABLE IF NOT EXISTS session_tail_cursors (session_id TEXT PRIMARY KEY, cursor TEXT NOT NULL, updated_at TEXT NOT NULL)",
			);
			host.database.execute(
				"UPDATE inbound_messages SET bound_session_id = (SELECT gjc_session_id FROM sessions WHERE sessions.origin_key = inbound_messages.origin_key AND sessions.epoch = inbound_messages.batch_epoch AND sessions.gjc_session_id <> '') WHERE bound_session_id IS NULL AND batch_state IN ('settled', 'accepted')",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(17, new Date().toISOString());
		});
	}
	if (current < 18) {
		host.withTransaction(() => {
			// dispatched_at: wall-clock stamped at bind time, BEFORE the send, so a
			// tail-less reconcile has a transcript floor that can never postdate
			// the answer (accepted_at is stamped after the CLI returns and can).
			// terminal_delivery_id: which ledger delivery satisfied this batch's
			// one terminal reply slot; a later terminal for the same batch is a
			// no-op regardless of text.
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(inbound_messages)")
					.all()
					.map((row) => row.name),
			);
			for (const [name, declaration] of [
				["dispatched_at", "TEXT"],
				["terminal_delivery_id", "TEXT"],
			] as const)
				if (!columns.has(name)) host.database.execute(`ALTER TABLE inbound_messages ADD COLUMN ${name} ${declaration}`);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(18, new Date().toISOString());
		});
	}
	if (current < 19) {
		host.withTransaction(() => {
			// The batch model is gone: no settle window, no coalesced members, no
			// expiry. One trigger row = one turn; steers attach to the running
			// turn's op-ref. Rebuilt table because SQLite cannot drop CHECKed
			// columns in place. Preserved per row: bound_session_id (reattach
			// after restart), dispatched_at (the attribution floor) and
			// terminal_delivery_id (restart-safe per-part terminal claim).
			// A v18 nonterminal batch maps to a nonterminal turn on its trigger.
			// Its `member` rows were part of that batch's ONE prompt: members of
			// an accepted batch (the runtime holds the op, they were sent) become
			// done input attributed to the turn, like steers. Members of a
			// settled+bound batch sit in the send/ack crash window - the prompt
			// may or may not have reached the runtime - so they ride with the
			// trigger as pending `steer`/`bound` rows and are decided WITH it by
			// recovery (accepted -> done input; send proven absent -> released
			// to plain pending together). Members of a settled+unbound batch
			// were never sent and go back to plain pending. Nothing is deleted.
			// Legacy `processing` rows (the pre-actor claim path, whose startup
			// normalisation is gone) return to pending.
			host.database.execute(
				"CREATE TABLE inbound_messages_v19 (message_id TEXT PRIMARY KEY, origin_key TEXT NOT NULL, origin_ref_json TEXT NOT NULL, body TEXT NOT NULL, engagement_json TEXT, state TEXT NOT NULL CHECK(state IN ('pending','processing','done')), received_at TEXT NOT NULL, turn_role TEXT CHECK(turn_role IS NULL OR turn_role IN ('trigger', 'steer')), turn_epoch INTEGER, turn_state TEXT CHECK(turn_state IS NULL OR turn_state IN ('bound', 'accepted', 'done')), turn_op_ref TEXT, bound_session_id TEXT, dispatched_at TEXT, terminal_delivery_id TEXT)",
			);
			host.database.execute(
				"INSERT INTO inbound_messages_v19 (message_id, origin_key, origin_ref_json, body, engagement_json, state, received_at) SELECT message_id, origin_key, origin_ref_json, body, engagement_json, CASE state WHEN 'processing' THEN 'pending' ELSE state END, received_at FROM inbound_messages",
			);
			// Triggers that were bound (session chosen) keep their turn; an unbound
			// settled trigger never had an operation and returns to plain pending.
			host.database.execute(
				"UPDATE inbound_messages_v19 SET turn_role = 'trigger', turn_epoch = src.batch_epoch, turn_state = CASE src.batch_state WHEN 'settled' THEN 'bound' ELSE src.batch_state END, turn_op_ref = src.attributed_op_ref, bound_session_id = src.bound_session_id, dispatched_at = src.dispatched_at, terminal_delivery_id = src.terminal_delivery_id FROM inbound_messages AS src WHERE src.message_id = inbound_messages_v19.message_id AND src.batch_role = 'trigger' AND src.attributed_op_ref IS NOT NULL AND (src.batch_state <> 'settled' OR src.bound_session_id IS NOT NULL)",
			);
			host.database.execute(
				"UPDATE inbound_messages_v19 SET turn_role = 'steer', turn_epoch = src.batch_epoch, turn_state = 'done', turn_op_ref = src.attributed_op_ref FROM inbound_messages AS src WHERE src.message_id = inbound_messages_v19.message_id AND src.batch_role = 'steer'",
			);
			host.database.execute(
				"UPDATE inbound_messages_v19 SET state = 'done', turn_role = 'steer', turn_epoch = src.batch_epoch, turn_state = 'done', turn_op_ref = src.attributed_op_ref FROM inbound_messages AS src WHERE src.message_id = inbound_messages_v19.message_id AND src.batch_role = 'member' AND src.batch_state IN ('accepted', 'done')",
			);
			host.database.execute(
				"UPDATE inbound_messages_v19 SET turn_role = 'steer', turn_epoch = src.batch_epoch, turn_state = 'bound', turn_op_ref = src.attributed_op_ref FROM inbound_messages AS src WHERE src.message_id = inbound_messages_v19.message_id AND src.batch_role = 'member' AND src.batch_state = 'settled' AND src.bound_session_id IS NOT NULL AND src.state = 'pending'",
			);
			host.database.execute("DROP TABLE inbound_messages");
			host.database.execute("ALTER TABLE inbound_messages_v19 RENAME TO inbound_messages");
			host.database.execute("CREATE INDEX inbound_messages_claim ON inbound_messages (origin_key, state, received_at)");
			host.database.execute(
				"CREATE UNIQUE INDEX inbound_messages_nonterminal_trigger ON inbound_messages (origin_key, turn_epoch) WHERE turn_role = 'trigger' AND turn_state IN ('bound', 'accepted')",
			);
			host.database.execute(
				"CREATE UNIQUE INDEX inbound_messages_turn_trigger ON inbound_messages (turn_op_ref) WHERE turn_role = 'trigger'",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(19, new Date().toISOString());
		});
	}
	if (current < 20) {
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitors)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("model_json")) host.database.execute("ALTER TABLE monitors ADD COLUMN model_json TEXT");
			if (!columns.has("service_tier")) host.database.execute("ALTER TABLE monitors ADD COLUMN service_tier TEXT");
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(20, new Date().toISOString());
		});
	}
	if (current < 21) {
		host.withTransaction(() => {
			// Existing lane history is preserved verbatim. Recovery explicitly adopts
			// historical open attempts without inventing a target or dispatch proof.
			host.database.execute(`CREATE TABLE work_attempt_runtime (
				op_ref TEXT PRIMARY KEY, job_id TEXT NOT NULL, lane_key TEXT NOT NULL,
				session_id TEXT NOT NULL, version INTEGER NOT NULL CHECK(version >= 0),
				settled_at TEXT, delivery_id TEXT NOT NULL UNIQUE,
				record_json TEXT NOT NULL CHECK(length(record_json) <= 16384));
				CREATE UNIQUE INDEX work_attempt_open_lane ON work_attempt_runtime(lane_key) WHERE settled_at IS NULL;`);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(21, new Date().toISOString());
		});
	}
	if (current < 22) {
		host.withTransaction(() => {
			host.database.execute(`CREATE TABLE IF NOT EXISTS broker_authority (
				singleton INTEGER PRIMARY KEY CHECK(singleton = 1), authority_key TEXT NOT NULL);
				CREATE TABLE broker_owned_bindings (
					authority_key TEXT NOT NULL, session_id TEXT NOT NULL, origin_key TEXT NOT NULL,
					epoch INTEGER NOT NULL CHECK(epoch >= 0), repo TEXT NOT NULL, created_at TEXT NOT NULL,
					PRIMARY KEY(authority_key, session_id), UNIQUE(authority_key, origin_key, epoch));
				CREATE TABLE broker_tail_cursors (
					authority_key TEXT NOT NULL, session_id TEXT NOT NULL, cursor TEXT NOT NULL, updated_at TEXT NOT NULL,
					PRIMARY KEY(authority_key, session_id));
				CREATE TABLE broker_cutovers (
					id TEXT PRIMARY KEY, old_authority TEXT, target_authority TEXT NOT NULL UNIQUE,
					evidence TEXT NOT NULL, disposition TEXT NOT NULL CHECK(disposition IN ('quiescent','quarantine')),
					snapshot_json TEXT NOT NULL, created_at TEXT NOT NULL);
				CREATE TABLE broker_quarantine (
					kind TEXT NOT NULL CHECK(kind IN ('inbound','work','monitor')), subject_id TEXT NOT NULL,
					cutover_id TEXT NOT NULL, PRIMARY KEY(kind, subject_id));
				CREATE TABLE broker_retired_sessions (session_id TEXT PRIMARY KEY, cutover_id TEXT NOT NULL);`);
			for (const table of [
				"broker_owned_bindings",
				"broker_cutovers",
				"broker_quarantine",
				"broker_retired_sessions",
			]) {
				for (const action of ["UPDATE", "DELETE"])
					host.database.execute(
						`CREATE TRIGGER ${table}_immutable_${action.toLowerCase()} BEFORE ${action} ON ${table} BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END`,
					);
			}
			for (const [kind, table, column] of [
				["inbound", "inbound_messages", "message_id"],
				["work", "lane_jobs", "job_id"],
				["work", "work_attempt_runtime", "job_id"],
				["monitor", "monitor_events", "event_id"],
				["monitor", "authored_outputs", "event_id"],
			] as const) {
				for (const action of ["UPDATE", "DELETE"])
					host.database.execute(`CREATE TRIGGER ${table}_quarantine_${action.toLowerCase()} BEFORE ${action} ON ${table}
					WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = '${kind}' AND subject_id = OLD.${column})
					BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END`);
			}
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(22, new Date().toISOString());
		});
	}
	if (current < 23) {
		host.withTransaction(() => {
			host.database.execute(
				"ALTER TABLE memory_intents ADD COLUMN quarantine_reason TEXT; ALTER TABLE memory_intents ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0 AND typeof(attempts) = 'integer')",
			);
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(23, new Date().toISOString());
		});
	}
	if (current < 24) {
		host.withTransaction(() => {
			host.database.execute(`
				ALTER TABLE inbound_messages ADD COLUMN source TEXT NOT NULL DEFAULT 'platform' CHECK(source IN ('platform','lane_report'));
				CREATE TABLE lane_reports (
					report_id TEXT PRIMARY KEY,
					parent_name TEXT NOT NULL,
					child_name TEXT NOT NULL,
					child_op_ref TEXT NOT NULL UNIQUE,
					body TEXT NOT NULL CHECK(length(CAST(body AS BLOB)) <= 2048),
					root_json TEXT,
					state TEXT NOT NULL CHECK(state IN ('pending','claimed','consumed','fallback','held','undeliverable')),
					claim_kind TEXT CHECK(claim_kind IS NULL OR claim_kind IN ('steer','wake')),
					claim_ref TEXT,
					claim_target_op_ref TEXT,
					claim_seq INTEGER NOT NULL DEFAULT 0 CHECK(claim_seq >= 0),
					hold_reason TEXT,
					consumed_op_ref TEXT,
					created_at TEXT NOT NULL,
					updated_at TEXT NOT NULL,
					CHECK(state NOT IN ('claimed','held') OR (claim_kind IS NOT NULL AND claim_ref IS NOT NULL)),
					CHECK(state <> 'pending' OR (claim_kind IS NULL AND claim_ref IS NULL AND claim_target_op_ref IS NULL)),
					CHECK(claim_kind IS NULL OR claim_seq > 0),
					CHECK(claim_kind IS NULL OR claim_kind <> 'steer' OR claim_target_op_ref IS NOT NULL),
					CHECK(claim_kind IS NULL OR claim_kind <> 'wake' OR claim_target_op_ref IS NULL),
					CHECK((state = 'consumed' AND consumed_op_ref IS NOT NULL) OR (state <> 'consumed' AND consumed_op_ref IS NULL))
				);
				CREATE INDEX lane_reports_parent_state ON lane_reports(parent_name, state, created_at);
				DROP TRIGGER IF EXISTS work_attempt_runtime_quarantine_update;
				DROP TRIGGER IF EXISTS work_attempt_runtime_quarantine_delete;
			`);
			for (const row of host.database
				.statement<{ op_ref: string; job_id: string; record_json: string }>(
					"SELECT op_ref, job_id, record_json FROM work_attempt_runtime",
				)
				.all()) {
				try {
					const legacy = JSON.parse(row.record_json) as Record<string, unknown>;
					workAssert(legacy && typeof legacy === "object" && !Array.isArray(legacy));
					const target = legacy.target;
					let parent: WorkParent | null = null;
					if (target !== null) {
						validateOriginRef(target as OriginRef);
						const origin = structuredClone(target as OriginRef);
						parent = { kind: "persona", originKey: originKey(origin), origin };
					}
					delete legacy.target;
					legacy.parent = parent;
					legacy.reportId = workAttemptReportId(host.instanceId, row.job_id, row.op_ref);
					legacy.wakeReportId = null;
					legacy.noticeHash = null;
					if (legacy.decision === "enqueued") legacy.decision = "fallback";
					const runtime = legacy as unknown as WorkAttemptRuntime;
					validateWorkRuntime(runtime, host.instanceId);
					workAssert(runtime.opRef === row.op_ref && runtime.jobId === row.job_id);
					host.database
						.statement("UPDATE work_attempt_runtime SET record_json = ? WHERE op_ref = ?")
						.run(JSON.stringify(runtime), row.op_ref);
				} catch {
					throw new DatabaseStartupError(
						"migration_corrupt",
						`schema v24 could not migrate work attempt ${row.op_ref}`,
					);
				}
			}
			host.database.execute(`
				CREATE TRIGGER work_attempt_runtime_quarantine_update BEFORE UPDATE ON work_attempt_runtime
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
				CREATE TRIGGER work_attempt_runtime_quarantine_delete BEFORE DELETE ON work_attempt_runtime
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(24, new Date().toISOString());
		});
	}
	if (current < 25) {
		host.withTransaction(() => {
			// Track each epoch's AGENTS.md baseline. Only the digest is persisted;
			// prompt content remains in the workspace and is re-read on each turn.
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(sessions)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("agents_md_epoch"))
				host.database.execute("ALTER TABLE sessions ADD COLUMN agents_md_epoch INTEGER NOT NULL DEFAULT -1");
			if (!columns.has("agents_md_digest"))
				host.database.execute("ALTER TABLE sessions ADD COLUMN agents_md_digest TEXT");
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(25, new Date().toISOString());
		});
	}
	if (current < 26) {
		host.withTransaction(() => {
			// Issue #171: the allowlisted classification of the latest failed attempt.
			const columns = host.database
				.statement<{ name: string }>("PRAGMA table_info(deliveries)")
				.all()
				.map((row) => row.name);
			if (!columns.includes("last_error")) host.database.execute("ALTER TABLE deliveries ADD COLUMN last_error TEXT");
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(26, new Date().toISOString());
		});
	}
	if (current < 27) {
		host.withTransaction(() => {
			// Issue #82: declared procedure files are re-read per firing and each
			// authoring event records the procedure version it was given.
			const columns = (table: string) =>
				new Set(
					host.database
						.statement<{ name: string }>(`PRAGMA table_info(${table})`)
						.all()
						.map((row) => row.name),
				);
			if (!columns("monitors").has("procedure_files_json"))
				host.database.execute("ALTER TABLE monitors ADD COLUMN procedure_files_json TEXT");
			if (!columns("monitor_events").has("procedure_json"))
				host.database.execute("ALTER TABLE monitor_events ADD COLUMN procedure_json TEXT");
			host.database
				.statement("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
				.run(27, new Date().toISOString());
		});
	}
	if (current < 28) {
		host.withTransaction(() => {
			// Issue #83: per-monitor overlap policy and the terminal `skipped` stage.
			// Rebuild monitor_events because its stage CHECK constraint must widen.
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitors)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("overlap"))
				host.database.execute(
					"ALTER TABLE monitors ADD COLUMN overlap TEXT NOT NULL DEFAULT 'queue' CHECK(overlap IN ('queue','skip'))",
				);
			host.database.execute(`CREATE TABLE monitor_events_v28 (event_id TEXT PRIMARY KEY, monitor_id TEXT NOT NULL, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, fired_at TEXT NOT NULL, stage TEXT NOT NULL CHECK(stage IN ('admitted','batched','dispatched','authored','delivered','authored_no_delivery','failed','failed_no_retry','skipped')), batch_id TEXT, dispatch_attempts INTEGER NOT NULL DEFAULT 0, skipped_by TEXT, updated_at TEXT NOT NULL, procedure_json TEXT);
INSERT INTO monitor_events_v28 (event_id, monitor_id, event_type, payload_json, fired_at, stage, batch_id, dispatch_attempts, updated_at, procedure_json) SELECT event_id, monitor_id, event_type, payload_json, fired_at, stage, batch_id, dispatch_attempts, updated_at, procedure_json FROM monitor_events ORDER BY rowid;
DROP TABLE monitor_events;
ALTER TABLE monitor_events_v28 RENAME TO monitor_events;
CREATE INDEX monitor_events_monitor_stage ON monitor_events (monitor_id, stage);`);
			for (const action of ["UPDATE", "DELETE"])
				host.database.execute(`CREATE TRIGGER monitor_events_quarantine_${action.toLowerCase()} BEFORE ${action} ON monitor_events
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'monitor' AND subject_id = OLD.event_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(28, new Date().toISOString());
		});
	}
	if (current < 29) {
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitor_failures)")
					.all()
					.map((row) => row.name),
			);
			const additions = [
				[
					"protocol_reason",
					"TEXT CHECK(protocol_reason IS NULL OR protocol_reason IN ('protocol_response_not_array', 'protocol_entry_missing_field', 'protocol_unknown_event', 'protocol_duplicate_event', 'protocol_omitted_event', 'protocol_unparseable_json', 'protocol_off_contract'))",
				],
				[
					"response_byte_length",
					"INTEGER CHECK(response_byte_length IS NULL OR (typeof(response_byte_length) = 'integer' AND response_byte_length BETWEEN 0 AND 9007199254740991))",
				],
				[
					"response_entry_count",
					"INTEGER CHECK(response_entry_count IS NULL OR (typeof(response_entry_count) = 'integer' AND response_entry_count BETWEEN 0 AND 9007199254740991))",
				],
			] as const;
			for (const [name, declaration] of additions)
				if (!columns.has(name)) host.database.execute(`ALTER TABLE monitor_failures ADD COLUMN ${name} ${declaration}`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(29, new Date().toISOString());
		});
	}
	if (current < 30) {
		// Hot-path lookup indexes (deliveries by turn, monitor events by batch / open / authored)
		// and the age indexes behind the retention sweep. Predicates are spelled exactly as the
		// queries spell them so SQLite can prove they imply the partial index.
		host.withTransaction(() => {
			host.database.execute(`
				CREATE INDEX IF NOT EXISTS inbound_messages_gc ON inbound_messages(received_at) WHERE state = 'done';
				CREATE INDEX IF NOT EXISTS deliveries_gc ON deliveries(state, updated_at);
				CREATE INDEX IF NOT EXISTS deliveries_turn ON deliveries(turn_id);
				CREATE INDEX IF NOT EXISTS monitor_events_gc ON monitor_events(updated_at) WHERE stage IN ('delivered','authored_no_delivery','failed_no_retry','skipped');
				CREATE INDEX IF NOT EXISTS monitor_events_open ON monitor_events(fired_at) WHERE stage NOT IN ('delivered','authored_no_delivery','failed_no_retry','skipped');
				CREATE INDEX IF NOT EXISTS monitor_events_batch ON monitor_events(batch_id);
				CREATE INDEX IF NOT EXISTS monitor_events_authored ON monitor_events(batch_id) WHERE stage = 'authored';
				CREATE INDEX IF NOT EXISTS monitor_events_monitor ON monitor_events(monitor_id, fired_at);
				CREATE INDEX IF NOT EXISTS lane_reports_gc ON lane_reports(updated_at) WHERE state IN ('consumed','fallback','undeliverable');
				CREATE INDEX IF NOT EXISTS monitor_slots_gc ON monitor_slots(slot_at);
				CREATE INDEX IF NOT EXISTS memory_intents_open ON memory_intents(created_at) WHERE state <> 'receipted';
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(30, new Date().toISOString());
		});
	}
	if (current < 31) {
		// Migration 25 was edited after it shipped to add the AGENTS.md baseline
		// columns, so every database that recorded 25 before that edit is at a
		// version that claims the columns exist while they do not. Backfill them
		// here instead of re-running 25, which is already recorded.
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(sessions)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("agents_md_epoch"))
				host.database.execute("ALTER TABLE sessions ADD COLUMN agents_md_epoch INTEGER NOT NULL DEFAULT -1");
			if (!columns.has("agents_md_digest"))
				host.database.execute("ALTER TABLE sessions ADD COLUMN agents_md_digest TEXT");
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(31, new Date().toISOString());
		});
	}
	if (current < 32) {
		// Issue #367: Add index to conversation_context (consumed_at, received_at) to support
		// efficient batched retention DELETE and unconsumed GROUP BY scan in contextMaintain().
		host.withTransaction(() => {
			host.database.execute(
				"CREATE INDEX IF NOT EXISTS conversation_context_retention ON conversation_context (consumed_at, received_at)",
			);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(32, new Date().toISOString());
		});
	}
	if (current < 33) {
		// Issue #369: Add the terminal contract_unmet stage while retaining every monitor index.
		host.withTransaction(() => {
			host.database.execute(`CREATE TABLE monitor_events_v33 (event_id TEXT PRIMARY KEY, monitor_id TEXT NOT NULL, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, fired_at TEXT NOT NULL, stage TEXT NOT NULL CHECK(stage IN ('admitted','batched','dispatched','authored','delivered','authored_no_delivery','failed','failed_no_retry','skipped','contract_unmet')), batch_id TEXT, dispatch_attempts INTEGER NOT NULL DEFAULT 0, skipped_by TEXT, updated_at TEXT NOT NULL, procedure_json TEXT);
INSERT INTO monitor_events_v33 (event_id, monitor_id, event_type, payload_json, fired_at, stage, batch_id, dispatch_attempts, skipped_by, updated_at, procedure_json) SELECT event_id, monitor_id, event_type, payload_json, fired_at, stage, batch_id, dispatch_attempts, skipped_by, updated_at, procedure_json FROM monitor_events ORDER BY rowid;
DROP TABLE monitor_events;
ALTER TABLE monitor_events_v33 RENAME TO monitor_events;
CREATE INDEX monitor_events_monitor_stage ON monitor_events (monitor_id, stage);
CREATE INDEX monitor_events_gc ON monitor_events(updated_at) WHERE stage IN ('delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet');
CREATE INDEX monitor_events_open ON monitor_events(fired_at) WHERE stage NOT IN ('delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet');
CREATE INDEX monitor_events_batch ON monitor_events(batch_id);
CREATE INDEX monitor_events_authored ON monitor_events(batch_id) WHERE stage = 'authored';
CREATE INDEX monitor_events_monitor ON monitor_events(monitor_id, fired_at);`);
			for (const action of ["UPDATE", "DELETE"])
				host.database.execute(`CREATE TRIGGER monitor_events_quarantine_${action.toLowerCase()} BEFORE ${action} ON monitor_events
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'monitor' AND subject_id = OLD.event_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(33, new Date().toISOString());
		});
	}
	if (current < 34) {
		host.withTransaction(() => {
			host.database.execute(`CREATE TABLE IF NOT EXISTS cross_session_watches (
				watch_id TEXT PRIMARY KEY,
				watcher_origin_key TEXT NOT NULL,
				watcher_origin_ref_json TEXT NOT NULL,
				watched_origin_key TEXT NOT NULL,
				watched_origin_ref_json TEXT NOT NULL,
				handoff_chain_json TEXT NOT NULL,
				reason TEXT NOT NULL,
				expires_at TEXT NOT NULL,
				state TEXT NOT NULL CHECK(state IN ('pending','fired','expired')),
				registered_at TEXT NOT NULL,
				triggered_message_id TEXT,
				triggered_at TEXT,
				CHECK((state = 'fired' AND triggered_message_id IS NOT NULL AND triggered_at IS NOT NULL) OR (state <> 'fired' AND triggered_message_id IS NULL AND triggered_at IS NULL))
			);
			CREATE UNIQUE INDEX IF NOT EXISTS cross_session_watches_pending_pair ON cross_session_watches(watcher_origin_key, watched_origin_key) WHERE state = 'pending';
			CREATE INDEX IF NOT EXISTS cross_session_watches_pending_target ON cross_session_watches(watched_origin_key, expires_at) WHERE state = 'pending';
			CREATE INDEX IF NOT EXISTS cross_session_watches_retention ON cross_session_watches(state, expires_at, triggered_at);`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(34, new Date().toISOString());
		});
	}
	if (current < 35) {
		// Issue #481: Add awaiting_checks without rewriting the already-deployed v33/v34 migrations.
		host.withTransaction(() => {
			host.database.execute(`
				CREATE TABLE lane_jobs_v35 (
					job_id TEXT PRIMARY KEY,
					lane_key TEXT NOT NULL UNIQUE,
					branch TEXT NOT NULL,
					worktree_path TEXT NOT NULL,
					state TEXT NOT NULL CHECK(state IN ('running','attempt_ended','awaiting_operator','awaiting_checks','stalled','done','aborted')),
					record_json TEXT NOT NULL,
					created_at TEXT NOT NULL,
					updated_at TEXT NOT NULL
				);
				INSERT INTO lane_jobs_v35 SELECT * FROM lane_jobs;
				DROP TABLE lane_jobs;
				ALTER TABLE lane_jobs_v35 RENAME TO lane_jobs;
			`);
			host.database.execute(`
				CREATE TRIGGER lane_jobs_quarantine_update BEFORE UPDATE ON lane_jobs
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
				CREATE TRIGGER lane_jobs_quarantine_delete BEFORE DELETE ON lane_jobs
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(35, new Date().toISOString());
		});
	}
	if (current < 36) {
		// Issue #567: durable journal of work-attempt, lane-job and outbox row snapshots. Existing
		// rows are seeded as baseline events so replay from the journal alone covers pre-v36 state.
		// A database whose v36 record was removed restarts its journal from the current projections.
		host.withTransaction(() => {
			host.database.execute(
				`DROP TABLE IF EXISTS work_journal;
				CREATE TABLE work_journal (
					seq INTEGER PRIMARY KEY AUTOINCREMENT,
					entity TEXT NOT NULL CHECK(entity IN ('attempt','lane_job','delivery')),
					entity_key TEXT NOT NULL,
					event_type TEXT NOT NULL CHECK(event_type IN (
						'baseline',
						'attempt_started','attempt_accepted','attempt_terminal','attempt_updated','attempt_settled','attempt_reconciled',
						'lane_job_running','lane_job_attempt_ended','lane_job_awaiting_operator','lane_job_awaiting_checks','lane_job_stalled','lane_job_done','lane_job_aborted',
						'delivery_queued','delivery_inflight','delivery_confirmed','delivery_failed','delivery_expired','delivery_requeued','delivery_deleted'
					)),
					row_json TEXT CHECK(row_json IS NULL OR json_valid(row_json)),
					recorded_at TEXT NOT NULL
				);
				CREATE INDEX work_journal_entity_key ON work_journal(entity, entity_key, seq);
				CREATE INDEX work_journal_recorded_at ON work_journal(recorded_at);`,
			);
			const seededAt = new Date().toISOString();
			for (const entity of ["lane_job", "attempt", "delivery"] as const satisfies readonly JournalEntity[]) {
				const { table, key } = JOURNAL_PROJECTIONS[entity];
				// Columns from later migrations are not present yet; omit them from baseline
				// snapshots and let replay normalize missing fields.
				const present = new Set(
					host.database
						.statement<{ name: string }>(`PRAGMA table_info(${table})`)
						.all()
						.map((row) => row.name),
				);
				const columns = JOURNAL_PROJECTIONS[entity].columns.filter((column) => present.has(column));
				host.database
					.statement(
						`INSERT INTO work_journal (entity, entity_key, event_type, row_json, recorded_at) SELECT ?, ${key}, 'baseline', ${journalSnapshotSql(entity, columns)}, ? FROM ${table} ORDER BY ${key}`,
					)
					.run(entity, seededAt);
			}
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(36, new Date().toISOString());
		});
	}
	if (current < 37) {
		// Issue #568: broker mutation journal. A row is written as `pending` in its
		// own transaction BEFORE the broker call and resolved after it, so a crash
		// between the two leaves an intent that the retry replays under the same
		// broker-side reference instead of minting a second operation.
		host.withTransaction(() => {
			host.database.execute(`
				CREATE TABLE IF NOT EXISTS broker_operations (
					authority_key TEXT NOT NULL,
					operation TEXT NOT NULL CHECK(operation IN ('session.create','turn.prompt','session.close')),
					scope TEXT NOT NULL,
					operation_ref TEXT NOT NULL,
					request_json TEXT NOT NULL,
					state TEXT NOT NULL CHECK(state IN ('pending','complete')),
					result_json TEXT,
					created_at TEXT NOT NULL,
					completed_at TEXT,
					PRIMARY KEY(authority_key, operation, scope),
					CHECK((state = 'complete' AND result_json IS NOT NULL AND completed_at IS NOT NULL) OR (state = 'pending' AND result_json IS NULL AND completed_at IS NULL))
				);
				CREATE INDEX IF NOT EXISTS broker_operations_completed ON broker_operations(state, completed_at);
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(37, new Date().toISOString());
		});
	}
	if (current < 38) {
		// Issue #625: thread muting. When a bot replies with [SHUTUP], the thread
		// is muted, suppressing LLM turns for unmentioned follow-ups until the next
		// mention or reply to the bot. Persisted across restarts.
		host.withTransaction(() => {
			host.database.execute(`
				CREATE TABLE IF NOT EXISTS thread_mutes (
					thread_origin_key TEXT PRIMARY KEY,
					muted_at TEXT NOT NULL,
					CHECK(thread_origin_key LIKE 'slack/thread/%' OR thread_origin_key LIKE 'discord/thread/%')
				);
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(38, new Date().toISOString());
		});
	}
	if (current < 39) {
		// Issue #685: durable send intent on a bound trigger. A bound row without
		// it never reached `turn.prompt` and is requeued by recovery. Rows bound
		// before this column existed have unknown send history, so they are
		// stamped conservatively and keep the reconcile path (never resent).
		// send_context_json (#686): the conversation-context ids the prompt
		// rendered, claimed with the intent so a held or settled operation's
		// inputs are never re-rendered as unread into a later prompt.
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(inbound_messages)")
					.all()
					.map((row) => row.name),
			);
			for (const name of ["send_attempted_at", "send_context_json"])
				if (!columns.has(name)) host.database.execute(`ALTER TABLE inbound_messages ADD COLUMN ${name} TEXT`);
			// The legacy prompt's rendered context is unknown, and the backfilled
			// stamp is only a lower bound on when it rendered. The defensible upper
			// bound is this migration: no pre-upgrade prompt can have rendered a row
			// that did not exist yet. Claim every unread row of the origin now, so a
			// legacy hold never re-renders its inputs and later rows stay unread.
			// Quarantined rows belong to a retired broker authority: they are never
			// replayed, and their quarantine trigger aborts any UPDATE, so they keep
			// their pre-upgrade shape.
			host.database.execute(`
				UPDATE inbound_messages SET send_attempted_at = COALESCE(dispatched_at, received_at)
					WHERE turn_role = 'trigger' AND turn_state IN ('bound', 'accepted') AND send_attempted_at IS NULL
					AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = inbound_messages.message_id);
				UPDATE inbound_messages SET send_context_json = (
						SELECT json_group_array(c.message_id) FROM conversation_context c
						WHERE c.origin_key = inbound_messages.origin_key AND c.consumed_at IS NULL
					)
					WHERE turn_role = 'trigger' AND turn_state IN ('bound', 'accepted') AND send_context_json IS NULL
					AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = inbound_messages.message_id);
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(39, new Date().toISOString());
		});
	}
	if (current < 40) {
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitors)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("context_roll_tokens"))
				host.database.execute("ALTER TABLE monitors ADD COLUMN context_roll_tokens INTEGER");
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(40, new Date().toISOString());
		});
	}
	if (current < 41) {
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitor_failures)")
					.all()
					.map((row) => row.name),
			);
			const additions: Array<[string, string]> = [
				["session_id", "TEXT"],
				["op_ref", "TEXT"],
			];
			for (const [name, declaration] of additions)
				if (!columns.has(name)) host.database.execute(`ALTER TABLE monitor_failures ADD COLUMN ${name} ${declaration}`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(41, new Date().toISOString());
		});
	}
	if (current < 42) {
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(inbound_messages)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("images_json"))
				host.database.execute("ALTER TABLE inbound_messages ADD COLUMN images_json TEXT");
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(42, new Date().toISOString());
		});
	}
	if (current < 43) {
		// Follow-up to #738: the idle-fenced close (`session.close` with `ifIdle: true`)
		// is journaled as its own operation kind, distinct from the forced close.
		host.withTransaction(() => {
			host.database.execute(`
				CREATE TABLE broker_operations_v43 (
					authority_key TEXT NOT NULL,
					operation TEXT NOT NULL CHECK(operation IN ('session.create','turn.prompt','session.close','session.close_if_idle')),
					scope TEXT NOT NULL,
					operation_ref TEXT NOT NULL,
					request_json TEXT NOT NULL,
					state TEXT NOT NULL CHECK(state IN ('pending','complete')),
					result_json TEXT,
					created_at TEXT NOT NULL,
					completed_at TEXT,
					PRIMARY KEY(authority_key, operation, scope),
					CHECK((state = 'complete' AND result_json IS NOT NULL AND completed_at IS NOT NULL) OR (state = 'pending' AND result_json IS NULL AND completed_at IS NULL))
				);
				INSERT INTO broker_operations_v43 (authority_key, operation, scope, operation_ref, request_json, state, result_json, created_at, completed_at)
					SELECT authority_key, operation, scope, operation_ref, request_json, state, result_json, created_at, completed_at FROM broker_operations;
				DROP TABLE broker_operations;
				ALTER TABLE broker_operations_v43 RENAME TO broker_operations;
				CREATE INDEX IF NOT EXISTS broker_operations_completed ON broker_operations(state, completed_at);
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(43, new Date().toISOString());
		});
	}
	if (current < 44) {
		host.withTransaction(() => {
			const sequence =
				host.database.statement<{ seq: number }>("SELECT seq FROM sqlite_sequence WHERE name = 'work_journal'").get()
					?.seq ?? 0;
			host.database.execute(`
				CREATE TABLE lane_jobs_v44 (
					job_id TEXT PRIMARY KEY, lane_key TEXT NOT NULL UNIQUE, branch TEXT NOT NULL, worktree_path TEXT NOT NULL,
					state TEXT NOT NULL CHECK(state IN ('running','attempt_ended','awaiting_operator','awaiting_checks','stalled','done','aborted','disposed')),
					record_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
				);
				INSERT INTO lane_jobs_v44 SELECT * FROM lane_jobs;
				DROP TABLE lane_jobs;
				ALTER TABLE lane_jobs_v44 RENAME TO lane_jobs;
				CREATE TRIGGER lane_jobs_quarantine_update BEFORE UPDATE ON lane_jobs
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
				CREATE TRIGGER lane_jobs_quarantine_delete BEFORE DELETE ON lane_jobs
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
				CREATE TABLE work_journal_v44 (
					seq INTEGER PRIMARY KEY AUTOINCREMENT,
					entity TEXT NOT NULL CHECK(entity IN ('attempt','lane_job','delivery')),
					entity_key TEXT NOT NULL,
					event_type TEXT NOT NULL CHECK(event_type IN (
						'baseline','attempt_started','attempt_accepted','attempt_terminal','attempt_updated','attempt_settled','attempt_reconciled',
						'lane_job_running','lane_job_attempt_ended','lane_job_awaiting_operator','lane_job_awaiting_checks','lane_job_stalled','lane_job_done','lane_job_aborted','lane_job_disposed',
						'delivery_queued','delivery_inflight','delivery_confirmed','delivery_failed','delivery_expired','delivery_requeued','delivery_deleted'
					)),
					row_json TEXT CHECK(row_json IS NULL OR json_valid(row_json)), recorded_at TEXT NOT NULL
				);
				INSERT INTO work_journal_v44 SELECT * FROM work_journal;
				DROP TABLE work_journal;
				ALTER TABLE work_journal_v44 RENAME TO work_journal;
				CREATE INDEX work_journal_entity_key ON work_journal(entity, entity_key, seq);
				CREATE INDEX work_journal_recorded_at ON work_journal(recorded_at);
			`);
			host.database.statement("UPDATE sqlite_sequence SET seq = MAX(seq, ?) WHERE name = 'work_journal'").run(sequence);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(44, new Date().toISOString());
		});
	}
	if (current < 45) {
		// Version 5 lane jobs carry retainedReports outside bounded hold history. Promote legacy
		// no_target holds and undeliverable lane_reports before retention can prune the evidence.
		// Legacy v44 fixtures may omit some tables; only touch tables that exist.
		host.withTransaction(() => {
			const tableExists = (name: string) =>
				Boolean(
					host.database.statement("SELECT 1 AS present FROM sqlite_master WHERE type = 'table' AND name = ?").get(name),
				);
			if (tableExists("conversation_context") && tableExists("conversation_context_state"))
				host.database.execute(`
					CREATE TABLE conversation_context_v45 (
					context_row_id INTEGER PRIMARY KEY AUTOINCREMENT,
					message_id TEXT UNIQUE, origin_key TEXT NOT NULL, author_id TEXT, author_name TEXT,
					body TEXT NOT NULL, received_at TEXT NOT NULL, consumed_at TEXT
				);
				INSERT INTO conversation_context_v45 (context_row_id, message_id, origin_key, author_id, author_name, body, received_at, consumed_at)
					SELECT rowid, message_id, origin_key, author_id, author_name, body, received_at, consumed_at FROM conversation_context;
				DROP TABLE conversation_context;
				ALTER TABLE conversation_context_v45 RENAME TO conversation_context;
				CREATE INDEX conversation_context_unread ON conversation_context (origin_key, consumed_at, received_at);
				CREATE INDEX conversation_context_retention ON conversation_context (consumed_at, received_at);
				INSERT INTO sqlite_sequence (name, seq)
					SELECT 'conversation_context', (SELECT COALESCE(MAX(floor_row_id), 0) FROM conversation_context_state)
					WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = 'conversation_context');
				UPDATE sqlite_sequence SET seq = MAX(seq, (SELECT COALESCE(MAX(floor_row_id), 0) FROM conversation_context_state))
					WHERE name = 'conversation_context';
			`);
			promoteLegacyLaneReports(host);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(45, new Date().toISOString());
		});
	}
	if (current < 46) {
		// Coverage state lives in meta. Fence binaries that ignore its obligations.
		host.withTransaction(() => {
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(46, new Date().toISOString());
		});
	}
	if (current < 47) {
		host.withTransaction(() => {
			ensureChangeOnlySchema(host);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(47, new Date().toISOString());
		});
	}
	if (current < 48) {
		host.withTransaction(() => {
			// A publication-only v47 database from the merged branch skipped migration 47.
			ensureChangeOnlySchema(host);
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(authored_outputs)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("fact_key")) host.database.execute("ALTER TABLE authored_outputs ADD COLUMN fact_key TEXT");
			if (!columns.has("revision")) host.database.execute("ALTER TABLE authored_outputs ADD COLUMN revision TEXT");
			host.database.execute(`
				CREATE TABLE IF NOT EXISTS monitor_delivery_facts (
					delivery_id TEXT NOT NULL REFERENCES deliveries(delivery_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
					monitor_id TEXT NOT NULL REFERENCES monitors(monitor_id),
					origin_key TEXT NOT NULL,
					fact_key TEXT NOT NULL,
					revision TEXT NOT NULL,
					admission INTEGER NOT NULL,
					PRIMARY KEY(delivery_id, monitor_id, origin_key, fact_key, revision)
				);
				CREATE INDEX IF NOT EXISTS monitor_delivery_fact_delivery ON monitor_delivery_facts(delivery_id);
				INSERT INTO monitor_delivery_facts (delivery_id, monitor_id, origin_key, fact_key, revision, admission)
				SELECT delivery_id, monitor_id, origin_key, fact_key, revision, admission FROM monitor_fact_reservations
				WHERE 1
				ON CONFLICT(delivery_id, monitor_id, origin_key, fact_key, revision) DO NOTHING;
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(48, new Date().toISOString());
		});
	}
	if (current < 49) {
		host.withTransaction(() => {
			// NULL keeps legacy rows untouched; the registry infers their effective mode.
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitors)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("publication_json")) {
				host.database.execute("ALTER TABLE monitors ADD COLUMN publication_json TEXT");
			}
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(49, new Date().toISOString());
		});
	}
	if (current < 50) {
		host.withTransaction(() => {
			host.database.execute(`
				CREATE TABLE IF NOT EXISTS message_id_aliases (
					platform_message_id TEXT NOT NULL, alias_target TEXT NOT NULL, origin_key TEXT NOT NULL,
					PRIMARY KEY (origin_key, platform_message_id)
				)
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(50, new Date().toISOString());
		});
	}
	if (current < 51) {
		// Native continuous-coverage checkpoints persist monitor metadata that schema-50
		// binaries reject and can terminalize during recovery, so fence them explicitly.
		host.withTransaction(() => {
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(51, new Date().toISOString());
		});
	}
	if (current < 52) {
		host.withTransaction(() => {
			host.database.execute(`
				CREATE TABLE IF NOT EXISTS work_queue (
					id TEXT PRIMARY KEY,
					conversation_origin_key TEXT NOT NULL,
					name TEXT NOT NULL,
					text TEXT NOT NULL,
					cwd TEXT,
					repo TEXT,
					base_ref TEXT,
					model TEXT,
					notify_origin_key TEXT,
					state TEXT NOT NULL CHECK(state IN ('queued','started','removed')),
					lane_attempt_name TEXT,
					created_at TEXT NOT NULL,
					last_error TEXT,
					UNIQUE(conversation_origin_key, name)
				);
				CREATE TABLE IF NOT EXISTS work_queue_limit (
					conversation_origin_key TEXT PRIMARY KEY,
					"limit" INTEGER NOT NULL DEFAULT 4
				);
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(52, new Date().toISOString());
		});
	}
	if (current < 53) {
		host.withTransaction(() => {
			host.database.execute(`
				CREATE TABLE work_queue_v53 (
					id TEXT PRIMARY KEY,
					conversation_origin_key TEXT NOT NULL,
					name TEXT NOT NULL,
					text TEXT NOT NULL,
					cwd TEXT,
					repo TEXT,
					base_ref TEXT,
					model TEXT,
					notify_origin_key TEXT,
					state TEXT NOT NULL CHECK(state IN ('queued','started','removed')),
					lane_attempt_name TEXT,
					created_at TEXT NOT NULL,
					last_error TEXT
				);
				INSERT INTO work_queue_v53 SELECT * FROM work_queue;
				DROP TABLE work_queue;
				ALTER TABLE work_queue_v53 RENAME TO work_queue;
				CREATE UNIQUE INDEX work_queue_active_name ON work_queue(conversation_origin_key, name) WHERE state = 'queued';
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(53, new Date().toISOString());
		});
	}
	if (current < 54) {
		// Marker only: schema-53 gateways must refuse startup before sweeping or
		// replaying receipts whose operator_cancelled outcome they do not understand.
		host.withTransaction(() => {
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(54, new Date().toISOString());
		});
	}
	if (current < 55) {
		// Late-answer callbacks replay after a crash before watch cleanup; the
		// dedupe key makes their recall insertion idempotent.
		host.withTransaction(() => {
			ensureRecallDedupeSchema(host);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(55, new Date().toISOString());
		});
	}
	if (current < 56) {
		host.withTransaction(() => {
			// Heal a database stamped 55 by the monitor-only branch before recall dedupe.
			ensureRecallDedupeSchema(host);
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitor_events)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("session_origin_key"))
				host.database.execute("ALTER TABLE monitor_events ADD COLUMN session_origin_key TEXT");
			host.database.execute(
				"CREATE INDEX IF NOT EXISTS broker_operations_pending_session_create_scope ON broker_operations(scope) WHERE operation = 'session.create' AND state = 'pending'",
			);
			if (!columns.has("escalation_epoch")) {
				host.database.execute("ALTER TABLE monitor_events ADD COLUMN escalation_epoch INTEGER");
				// Legacy dispatch can follow a rotation. Only a failure tied to the
				// initial epoch proves the admission epoch; never infer it from
				// today's routing config, session, or a later replay.
				host.database.execute(`
					WITH evidence AS (
						SELECT f.event_id, MIN(b.origin_key) AS origin
						FROM monitor_failures f LEFT JOIN broker_owned_bindings b ON b.session_id = f.session_id
						WHERE f.session_id IS NOT NULL
						GROUP BY f.event_id
						HAVING COUNT(*) = COUNT(b.origin_key) AND COUNT(DISTINCT b.origin_key) = 1
							AND MAX(b.epoch) = 0
					)
					UPDATE monitor_events AS e SET session_origin_key = evidence.origin, escalation_epoch = 0
					FROM evidence WHERE e.event_id = evidence.event_id
						AND e.stage IN ('failed_no_retry', 'contract_unmet')
						AND (e.session_origin_key IS NULL OR e.session_origin_key = evidence.origin)
						AND evidence.origin IN ('monitor/eventtype/' || e.event_type || '/parent=' || e.monitor_id,
							'monitor/eventtype/catch-all/parent=' || e.monitor_id)
						-- Never stitch a streak across a possible legacy recovery.
						AND NOT EXISTS (
							SELECT 1 FROM monitor_events s WHERE s.monitor_id = e.monitor_id
								AND (s.fired_at, s.rowid) > (e.fired_at, e.rowid)
								AND s.stage IN ('delivered', 'authored_no_delivery')
								AND (s.event_type = e.event_type OR evidence.origin = 'monitor/eventtype/catch-all/parent=' || e.monitor_id)
						);
					INSERT OR IGNORE INTO meta(key, value)
						SELECT 'monitor_escalation_pending:' || event_id, '1' FROM monitor_events
						WHERE escalation_epoch IS NOT NULL AND stage IN ('failed_no_retry', 'contract_unmet');
				`);
			}
			host.database.execute(
				"CREATE INDEX IF NOT EXISTS monitor_events_origin_epoch_recent ON monitor_events(monitor_id, session_origin_key, escalation_epoch, fired_at DESC)",
			);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(56, new Date().toISOString());
		});
	}
	if (current < 57) {
		// Marker only: schema-55 gateways accept the database but do not record
		// operator-retry provenance, so a rollback could otherwise write retries
		// that a later upgrade's one-time backfill cannot distinguish. Commit the
		// backfill and fence atomically so an interrupted upgrade cannot leave the
		// completion marker without the fence.
		host.withTransaction(() => {
			if (monitorRetryProvenanceBackfillNeeded(host)) backfillMonitorRetryProvenance(host);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(57, new Date().toISOString());
		});
	}
	// 58 is reserved by another schema change; no synthetic marker rows.
	if (current < 59) {
		// Nested private hold reports persist the captured effective owner so
		// cross-owner resumption can fail closed at delivery and recovery.
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(lane_reports)")
					.all()
					.map((row) => row.name),
			);
			// Minimal fixtures can reach v59 without the v24 lane_reports table.
			if (columns.size > 0 && !columns.has("owner_json"))
				host.database.execute("ALTER TABLE lane_reports ADD COLUMN owner_json TEXT");
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(59, new Date().toISOString());
		});
	}
	if (current < 60) {
		// Reconcile pre-fence pending work-lane reports: backfill provable source
		// links, cancel disposed-source rows, and quarantine unprovable rows.
		host.withTransaction(() => {
			const columns = (table: string) =>
				new Set(
					host.database
						.statement<{ name: string }>(`PRAGMA table_info(${table})`)
						.all()
						.map((row) => row.name),
				);
			const tables = new Set(
				host.database
					.statement<{ name: string }>("SELECT name FROM sqlite_master WHERE type = 'table'")
					.all()
					.map((row) => row.name),
			);
			const inboundColumns = tables.has("inbound_messages") ? columns("inbound_messages") : new Set<string>();
			const quarantineColumns = tables.has("broker_quarantine") ? columns("broker_quarantine") : new Set<string>();
			const metaColumns = tables.has("meta") ? columns("meta") : new Set<string>();
			if (
				["source", "state", "turn_state", "send_attempted_at"].every((name) => inboundColumns.has(name)) &&
				quarantineColumns.has("cutover_id") &&
				metaColumns.has("key") &&
				metaColumns.has("value")
			) {
				const pending = host.database
					.statement<{ message_id: string }>(
						`SELECT i.message_id FROM inbound_messages i
							WHERE i.source = 'lane_report' AND i.state = 'pending'
								AND (i.turn_state IS NULL OR (i.turn_state = 'bound' AND i.send_attempted_at IS NULL))
								AND i.message_id LIKE 'lane-report-%'
								AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = i.message_id)
							ORDER BY i.rowid`,
					)
					.all()
					.filter((row) => /^lane-report-[0-9a-f]{64}$/.test(row.message_id));
				if (pending.length > 0) {
					let known: ReadonlyMap<string, string> | undefined;
					const jobs = tables.has("lane_jobs")
						? host.database
								.statement<{ job_id: string; record_json: string }>("SELECT job_id, record_json FROM lane_jobs")
								.all()
								.map((row) => ({ jobId: row.job_id, recordJson: row.record_json }))
						: [];
					const attempts = tables.has("work_attempt_runtime")
						? host.database
								.statement<{ job_id: string; op_ref: string }>("SELECT job_id, op_ref FROM work_attempt_runtime")
								.all()
								.map((row) => ({ jobId: row.job_id, opRef: row.op_ref }))
						: [];
					for (const { message_id } of pending) {
						const recorded = host.database
							.statement<{ value: string }>("SELECT value FROM meta WHERE key = ?")
							.get(`lane-report-source:${message_id}`);
						let jobId = recorded?.value;
						if (jobId === undefined) {
							known ??= collectKnownLaneReportSources(host.instanceId, { jobs, attempts });
							jobId = known.get(message_id);
							if (jobId !== undefined)
								host.database
									.statement(
										"INSERT INTO meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
									)
									.run(`lane-report-source:${message_id}`, jobId);
						}
						if (jobId === undefined) {
							host.database
								.statement(
									"INSERT INTO broker_quarantine(kind, subject_id, cutover_id) VALUES (?, ?, ?) ON CONFLICT(kind, subject_id) DO NOTHING",
								)
								.run("inbound", message_id, "lane-report-source-reconcile");
							continue;
						}
						const lane = tables.has("lane_jobs")
							? host.database.statement<{ state: string }>("SELECT state FROM lane_jobs WHERE job_id = ?").get(jobId)
							: null;
						if (!lane) {
							host.database
								.statement(
									"INSERT INTO broker_quarantine(kind, subject_id, cutover_id) VALUES (?, ?, ?) ON CONFLICT(kind, subject_id) DO NOTHING",
								)
								.run("inbound", message_id, "lane-report-source-reconcile");
						} else if (lane.state === "disposed")
							host.database
								.statement(
									"UPDATE inbound_messages SET state = 'done', turn_state = CASE WHEN turn_state = 'bound' THEN 'done' ELSE turn_state END WHERE message_id = ? AND state = 'pending' AND (turn_state IS NULL OR (turn_state = 'bound' AND send_attempted_at IS NULL))",
								)
								.run(message_id);
					}
				}
			}
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(60, new Date().toISOString());
		});
	}
	if (current < 61) {
		host.withTransaction(() => {
			ensureMonitorRetryBudgetSchema(host);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(61, new Date().toISOString());
		});
	}
	// 58 is reserved by another schema change; no synthetic marker rows.
	if (current < 62) {
		// Requester-answer obligations and authored delivery provenance. Never infer
		// authorship from the destination or backfill old receipts. Databases at dev
		// schema 60 upgrade directly to 62; the migration is idempotent for partially
		// applied schemas.
		host.withTransaction(() => {
			const columns = host.database.statement<{ name: string }>("PRAGMA table_info(deliveries)").all();
			if (columns.length > 0 && !columns.some(({ name }) => name === "coordinator_origin_key"))
				host.database.execute("ALTER TABLE deliveries ADD COLUMN coordinator_origin_key TEXT");
			host.database.execute(`
				CREATE TABLE IF NOT EXISTS requester_answers (
					request_id TEXT PRIMARY KEY,
					origin_key TEXT NOT NULL,
					state TEXT NOT NULL CHECK(state IN ('open', 'delivered')),
					created_at TEXT NOT NULL,
					next_check_at TEXT NOT NULL,
					delivery_id TEXT,
					record_json TEXT NOT NULL CHECK(json_valid(record_json))
				);
				CREATE INDEX IF NOT EXISTS requester_answers_due ON requester_answers(state, next_check_at, request_id);
				CREATE INDEX IF NOT EXISTS requester_answers_origin ON requester_answers(origin_key, created_at, request_id);
				CREATE INDEX IF NOT EXISTS requester_answers_delivery ON requester_answers(delivery_id);
				CREATE TABLE IF NOT EXISTS requester_answer_links (
					request_id TEXT NOT NULL,
					op_ref TEXT NOT NULL,
					PRIMARY KEY(request_id, op_ref)
				);
				CREATE INDEX IF NOT EXISTS requester_answer_links_op ON requester_answer_links(op_ref);
			`);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(62, new Date().toISOString());
		});
	}
	if (current < 63) {
		// Schema-62 databases skipped migration 45, so promote eligible legacy reports
		// idempotently before a rollback can let retention prune the only evidence.
		host.withTransaction(() => {
			promoteLegacyLaneReports(host);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(63, new Date().toISOString());
		});
	}
	if (current < 64) {
		// Retry-budget provenance as schema 64 (#999); databases already at schema
		// 63 never entered the v61 block, so the retry-budget columns and legacy
		// failure attribution must be applied here. The migration is idempotent
		// for databases that already ran v61 or v63. Databases advancing past 64
		// must apply it before later migrations can stamp the high-water mark.
		host.withTransaction(() => {
			ensureMonitorRetryBudgetSchema(host);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(64, new Date().toISOString());
		});
	} else if (current >= 64 && monitorRetryBudgetSchemaNeedsRepair(host)) {
		// Repair databases already stamped 64/65 by branches that advanced past
		// the reserved v64 migration.
		host.withTransaction(() => ensureMonitorRetryBudgetSchema(host));
	}
	if (current < 65) {
		// Schema-64 databases can come from two paths: dev schema 64 already ran the
		// retry-budget migration, but released v0.5.6 recorded schema 64 with the
		// reaction cleanup and `/monitor` cutover instead and never ran v61. Re-apply
		// the idempotent retry-budget schema here so v0.5.6 databases gain the monitor
		// retry-budget columns and legacy failure attribution while dev schema-64
		// databases replay it as a no-op.
		// Pre-fix reaction rows persisted only author id/name, never whether the reactor
		// was a bot. They are unclassifiable, so retire pending legacy reaction rows
		// before unread selection; only post-migration human reactions enter context.
		// The base reaction producer used the synthetic `reaction/...` message-id
		// namespace; never match ordinary message text that merely starts `[reaction]`.
		// The `/monitor` command cutover timestamp is this migration's applied_at; older
		// Slack messages may have been swept by a pre-/monitor binary without a durable
		// identity marker and must not replay as fresh monitor mutations.
		host.withTransaction(() => {
			ensureMonitorRetryBudgetSchema(host);
			const hasContext = Boolean(
				host.database
					.statement("SELECT 1 AS present FROM sqlite_master WHERE type = 'table' AND name = 'conversation_context'")
					.get(),
			);
			if (hasContext)
				host.database
					.statement(
						"UPDATE conversation_context SET consumed_at = ? WHERE consumed_at IS NULL AND message_id LIKE 'reaction/%'",
					)
					.run(new Date().toISOString());
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(65, new Date().toISOString());
		});
	}
	if (current < 66) {
		// Durable event-linked first-attempt bind observations at schema 66 for
		// databases already at dev schema 65 (reaction cleanup / /monitor cutover),
		// fresh installs, and older upgrades. Its applied_at is the census coverage start.
		host.withTransaction(() => {
			ensureMonitorFirstAttemptBindObservations(host);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(66, new Date().toISOString());
		});
	}
	if (current < 67) {
		// A released v0.5.6 schema-64 database opened once by the base build can
		// commit schema 65 without the retry-budget columns: the base migration 65
		// did not call the repair. Re-apply the idempotent retry-budget schema for
		// every database already stamped 65 or 66 before monitor consumers run.
		host.withTransaction(() => {
			ensureMonitorRetryBudgetSchema(host);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(67, new Date().toISOString());
		});
	}
	if (current < 68) {
		// Context rows carry explicit human/bot provenance so a context-only thread
		// root authored by another bot cannot set the conversation locale. Backfill
		// only trustworthy provenance from matching platform inbound rows; legacy
		// rows without a classified inbound row stay NULL and are ignored as
		// human-language evidence, falling back to the configured/default locale.
		host.withTransaction(() => {
			const hasContext = Boolean(
				host.database
					.statement("SELECT 1 AS present FROM sqlite_master WHERE type = 'table' AND name = 'conversation_context'")
					.get(),
			);
			if (hasContext) {
				const columns = host.database.statement<{ name: string }>("PRAGMA table_info(conversation_context)").all();
				if (!columns.some(({ name }) => name === "author_is_bot"))
					host.database.execute("ALTER TABLE conversation_context ADD COLUMN author_is_bot INTEGER");
				const hasInbound = Boolean(
					host.database
						.statement("SELECT 1 AS present FROM sqlite_master WHERE type = 'table' AND name = 'inbound_messages'")
						.get(),
				);
				if (hasInbound)
					host.database.execute(`
						UPDATE conversation_context
						SET author_is_bot = CASE
							WHEN EXISTS (
								SELECT 1 FROM inbound_messages i
								WHERE i.message_id = conversation_context.message_id
									AND i.origin_key = conversation_context.origin_key
									AND i.source = 'platform'
									AND json_extract(i.engagement_json, '$.handoff') IS NULL
									AND json_extract(i.engagement_json, '$.authorIsBot') = 1
							) THEN 1
							ELSE 0
						END
						WHERE author_is_bot IS NULL
							AND EXISTS (
								SELECT 1 FROM inbound_messages i
								WHERE i.message_id = conversation_context.message_id
									AND i.origin_key = conversation_context.origin_key
									AND i.source = 'platform'
									AND json_extract(i.engagement_json, '$.handoff') IS NULL
							)
					`);
			}
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(68, new Date().toISOString());
		});
	}
	if (current < 69) {
		// Persist the adapter handoff fence so a confirmed replacement can distinguish a delivery
		// that was never handed off (safe to supersede) from one that expired after handoff
		// (ambiguous, possibly already visible in the channel).
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(deliveries)")
					.all()
					.map((row) => row.name),
			);
			if (columns.size > 0 && !columns.has("handed_off")) {
				host.database.execute("ALTER TABLE deliveries ADD COLUMN handed_off INTEGER NOT NULL DEFAULT 0");
				const hasJournal =
					host.database
						.statement<{ name: string }>(
							"SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'work_journal'",
						)
						.all().length > 0;
				if (columns.has("state") && columns.has("attempts") && hasJournal) {
					// Conservative backfill: any pre-fence row that left pending or was attempted may
					// already be visible in the channel. Requeue resets state and attempts, so inspect
					// every journal snapshot; without durable proof it never left pending, fail closed.
					host.database.execute(`
						UPDATE deliveries SET handed_off = 1
						WHERE handed_off = 0 AND (
							state <> 'pending' OR attempts > 0
							OR NOT EXISTS (
								SELECT 1 FROM work_journal j
								WHERE j.entity = 'delivery' AND j.entity_key = deliveries.delivery_id
									AND j.event_type = 'delivery_queued'
							)
							OR EXISTS (
								SELECT 1 FROM work_journal j
								WHERE j.entity = 'delivery' AND j.entity_key = deliveries.delivery_id
									AND (
										j.row_json IS NULL
										OR COALESCE(json_extract(j.row_json, '$.handed_off'), 0) = 1
										OR COALESCE(json_extract(j.row_json, '$.state'), 'pending') <> 'pending'
										OR COALESCE(json_extract(j.row_json, '$.attempts'), 0) > 0
									)
							)
						)
					`);
				} else if (columns.size > 0) {
					// Synthetic or history-less tables cannot prove a delivery was never handed off.
					host.database.execute("UPDATE deliveries SET handed_off = 1");
				}
			}
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(69, new Date().toISOString());
		});
	}
	if (current < 70) {
		// Broker quarantine rows stay immutable and append-only. Operator lifts add
		// separate provenance bound to the quarantine row's cutover and the latest
		// broker cutover sequence at lift time, so a later cutover re-quarantines the
		// subject instead of silently inheriting an old lift.
		host.withTransaction(() => {
			host.database.execute(`
				CREATE TABLE IF NOT EXISTS broker_quarantine_lifts (
					lift_id INTEGER PRIMARY KEY AUTOINCREMENT,
					kind TEXT NOT NULL CHECK(kind IN ('inbound','work','monitor')),
					subject_id TEXT NOT NULL,
					quarantine_cutover_id TEXT NOT NULL,
					cutover_seq INTEGER NOT NULL CHECK(cutover_seq >= 0),
					reason TEXT NOT NULL CHECK(length(CAST(reason AS BLOB)) > 0 AND length(CAST(reason AS BLOB)) <= 2048),
					evidence TEXT NOT NULL CHECK(length(CAST(evidence AS BLOB)) > 0 AND length(CAST(evidence AS BLOB)) <= 2048),
					audit_key TEXT NOT NULL CHECK(length(CAST(audit_key AS BLOB)) > 0 AND length(CAST(audit_key AS BLOB)) <= 2048),
					lifted_by TEXT NOT NULL CHECK(length(CAST(lifted_by AS BLOB)) > 0 AND length(CAST(lifted_by AS BLOB)) <= 2048),
					lifted_at TEXT NOT NULL
				);
				CREATE INDEX IF NOT EXISTS broker_quarantine_lifts_subject
					ON broker_quarantine_lifts(kind, subject_id, cutover_seq);
				DROP TRIGGER IF EXISTS broker_quarantine_lifts_immutable_update;
				CREATE TRIGGER broker_quarantine_lifts_immutable_update BEFORE UPDATE ON broker_quarantine_lifts
				BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
				DROP TRIGGER IF EXISTS broker_quarantine_lifts_immutable_delete;
				CREATE TRIGGER broker_quarantine_lifts_immutable_delete BEFORE DELETE ON broker_quarantine_lifts
				BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
			`);
			const tables = new Set(
				host.database
					.statement<{ name: string }>("SELECT name FROM sqlite_master WHERE type = 'table'")
					.all()
					.map((row) => row.name),
			);
			if (tables.has("broker_quarantine") && tables.has("broker_cutovers")) {
				for (const [table, column] of [
					["lane_jobs", "job_id"],
					["work_attempt_runtime", "job_id"],
				] as const) {
					if (!tables.has(table)) continue;
					const active = activeQuarantineSql("work", `OLD.${column}`);
					host.database.execute(`
						DROP TRIGGER IF EXISTS ${table}_quarantine_update;
						CREATE TRIGGER ${table}_quarantine_update BEFORE UPDATE ON ${table}
						WHEN EXISTS (SELECT 1 FROM broker_quarantine q WHERE ${active})
						BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
						DROP TRIGGER IF EXISTS ${table}_quarantine_delete;
						CREATE TRIGGER ${table}_quarantine_delete BEFORE DELETE ON ${table}
						WHEN EXISTS (SELECT 1 FROM broker_quarantine q WHERE ${active})
						BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
					`);
				}
			}
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(70, new Date().toISOString());
		});
	}
	if (current < 71) {
		// Schema 71 adds high-scale covering and partial indexes across sessions, inbox,
		// outbox, context, work lanes, monitors, broker operations, and memory intents so
		// 100k-session and 1k-concurrent-user workloads stay O(log N) instead of full-scanning.
		host.withTransaction(() => {
			const tables = new Set(
				host.database
					.statement<{ name: string }>("SELECT name FROM sqlite_master WHERE type = 'table'")
					.all()
					.map((row) => row.name),
			);
			const columnsByTable = new Map<string, Set<string>>();
			const tableColumns = (table: string): Set<string> => {
				let cols = columnsByTable.get(table);
				if (!cols) {
					cols = new Set(
						host.database
							.statement<{ name: string }>(`PRAGMA table_info(${table})`)
							.all()
							.map((row) => row.name),
					);
					columnsByTable.set(table, cols);
				}
				return cols;
			};
			const createIndex = (table: string, requiredColumns: readonly string[], sql: string) => {
				if (!tables.has(table)) return;
				const cols = tableColumns(table);
				if (requiredColumns.every((column) => cols.has(column))) host.database.execute(sql);
			};
			createIndex(
				"inbound_messages",
				["turn_op_ref", "state"],
				"CREATE INDEX IF NOT EXISTS inbound_messages_op_ref ON inbound_messages(turn_op_ref, state) WHERE turn_op_ref IS NOT NULL;",
			);
			createIndex(
				"inbound_messages",
				["state", "received_at", "origin_key"],
				"CREATE INDEX IF NOT EXISTS inbound_messages_open ON inbound_messages(state, received_at, origin_key) WHERE state <> 'done';",
			);
			createIndex(
				"inbound_messages",
				["origin_key", "received_at"],
				"CREATE INDEX IF NOT EXISTS inbound_messages_origin_received ON inbound_messages(origin_key, received_at DESC);",
			);
			createIndex(
				"inbound_messages",
				["dispatched_at", "turn_role", "turn_state"],
				"CREATE INDEX IF NOT EXISTS inbound_messages_dispatched ON inbound_messages(dispatched_at) WHERE turn_role = 'trigger' AND turn_state = 'done';",
			);
			createIndex(
				"deliveries",
				["origin_key", "state", "created_at"],
				"CREATE INDEX IF NOT EXISTS deliveries_origin_state_created ON deliveries(origin_key, state, created_at);",
			);
			createIndex(
				"deliveries",
				["created_at"],
				"CREATE INDEX IF NOT EXISTS deliveries_created_at ON deliveries(created_at);",
			);
			createIndex(
				"deliveries",
				["state", "updated_at"],
				"CREATE INDEX IF NOT EXISTS deliveries_open ON deliveries(state, updated_at) WHERE state NOT IN ('confirmed', 'expired');",
			);
			createIndex(
				"monitor_delivery_facts",
				["monitor_id"],
				"CREATE INDEX IF NOT EXISTS monitor_delivery_facts_monitor ON monitor_delivery_facts(monitor_id);",
			);
			createIndex(
				"conversation_context",
				["received_at", "consumed_at"],
				"CREATE INDEX IF NOT EXISTS conversation_context_consumed_retention ON conversation_context(received_at) WHERE consumed_at IS NOT NULL;",
			);
			createIndex(
				"conversation_context",
				["origin_key", "received_at"],
				"CREATE INDEX IF NOT EXISTS conversation_context_origin_received ON conversation_context(origin_key, received_at DESC);",
			);
			createIndex(
				"recall_snippets",
				["origin_key", "id"],
				"CREATE INDEX IF NOT EXISTS recall_snippets_origin_id ON recall_snippets(origin_key, id DESC);",
			);
			createIndex(
				"sessions",
				["gjc_session_id"],
				"CREATE INDEX IF NOT EXISTS sessions_gjc_session_id ON sessions(gjc_session_id);",
			);
			createIndex(
				"sessions",
				["created_at", "origin_key"],
				"CREATE INDEX IF NOT EXISTS sessions_created_origin ON sessions(created_at, origin_key);",
			);
			createIndex(
				"broker_operations",
				["operation", "operation_ref"],
				"CREATE INDEX IF NOT EXISTS broker_operations_op_ref ON broker_operations(operation, operation_ref);",
			);
			createIndex(
				"work_attempt_runtime",
				["op_ref", "settled_at"],
				"CREATE INDEX IF NOT EXISTS work_attempt_open_op_ref ON work_attempt_runtime(op_ref) WHERE settled_at IS NULL;",
			);
			createIndex(
				"lane_jobs",
				["state", "updated_at", "job_id"],
				"CREATE INDEX IF NOT EXISTS lane_jobs_state_updated ON lane_jobs(state, updated_at DESC, job_id DESC);",
			);
			createIndex(
				"lane_reports",
				["parent_name", "state", "created_at"],
				"CREATE INDEX IF NOT EXISTS lane_reports_open_parent ON lane_reports(parent_name, state, created_at) WHERE state IN ('pending', 'claimed', 'held');",
			);
			createIndex(
				"lane_reports",
				["child_name", "state"],
				"CREATE INDEX IF NOT EXISTS lane_reports_child ON lane_reports(child_name, state);",
			);
			createIndex(
				"work_queue",
				["conversation_origin_key", "created_at"],
				"CREATE INDEX IF NOT EXISTS work_queue_conv_created ON work_queue(conversation_origin_key, created_at);",
			);
			createIndex(
				"monitor_events",
				["updated_at", "event_id", "stage"],
				"CREATE INDEX IF NOT EXISTS monitor_events_open_updated ON monitor_events(updated_at, event_id) WHERE stage IN ('admitted', 'batched', 'dispatched', 'failed');",
			);
			createIndex(
				"monitor_events",
				["fired_at", "event_id"],
				"CREATE INDEX IF NOT EXISTS monitor_events_fired ON monitor_events(fired_at DESC, event_id DESC);",
			);
			createIndex(
				"monitor_events",
				["skipped_by"],
				"CREATE INDEX IF NOT EXISTS monitor_events_skipped_by ON monitor_events(skipped_by) WHERE skipped_by IS NOT NULL;",
			);
			createIndex(
				"monitor_failures",
				["code", "failed_at", "id"],
				"CREATE INDEX IF NOT EXISTS monitor_failures_code_failed ON monitor_failures(code, failed_at, id);",
			);
			createIndex(
				"memory_intents",
				["state", "created_at"],
				"CREATE INDEX IF NOT EXISTS memory_intents_state_created ON memory_intents(state, created_at);",
			);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(71, new Date().toISOString());
		});
	}
	if (current < 72) {
		// Optional canonical owner/repo identity binding a repo-followup monitor
		// to one full repository instead of its basename slug. Null legacy rows
		// cannot authorize lanes that persist a repository.
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitors)")
					.all()
					.map((row) => row.name),
			);
			if (columns.size > 0 && !columns.has("canonical_repository"))
				host.database.execute("ALTER TABLE monitors ADD COLUMN canonical_repository TEXT");
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(72, new Date().toISOString());
		});
	}
	if (current < 73) {
		// Read-only history snapshot attached by an adapter after it joined an existing
		// thread; rendered in the trigger's first-turn context and never dispatched on its own.
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(inbound_messages)")
					.all()
					.map((row) => row.name),
			);
			if (columns.size > 0 && !columns.has("history_json"))
				host.database.execute("ALTER TABLE inbound_messages ADD COLUMN history_json TEXT");
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(73, new Date().toISOString());
		});
	}
	if (current < 74) {
		// Persist the authoring deliver/don't-deliver decision with the output. Legacy
		// rows predate the field, so backfill them once using the exact pre-decision
		// rule they were written under (blank or silence-marker note means no delivery).
		// Runtime paths never re-derive this from text after migration. Quarantined
		// outputs are exempt: broker authority protects those rows from UPDATE, so
		// leave their pre-decision value unset (runtime reads fail closed).
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(authored_outputs)")
					.all()
					.map((row) => row.name),
			);
			if (columns.size > 0) {
				if (!columns.has("deliver")) host.database.execute("ALTER TABLE authored_outputs ADD COLUMN deliver INTEGER");
				const quarantineColumns = new Set(
					host.database
						.statement<{ name: string }>("PRAGMA table_info(broker_quarantine)")
						.all()
						.map((row) => row.name),
				);
				const excludeQuarantined =
					quarantineColumns.has("kind") && quarantineColumns.has("subject_id")
						? " AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'monitor' AND q.subject_id = authored_outputs.event_id)"
						: "";
				const legacy = host.database
					.statement<{ event_id: string; output_text: string }>(
						`SELECT event_id, output_text FROM authored_outputs WHERE deliver IS NULL${excludeQuarantined}`,
					)
					.all();
				const update = host.database.statement("UPDATE authored_outputs SET deliver = ? WHERE event_id = ?");
				for (const row of legacy) {
					const deliver = row.output_text.trim() !== "" && !isSilentOutput(row.output_text) ? 1 : 0;
					update.run(deliver, row.event_id);
				}
			}
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(74, new Date().toISOString());
		});
	}
	if (current < 75) {
		// Marker only: schema-74 gateways accept the database and load script triggers
		// carrying trigger.preAuthorCheck without enforcing pre-author skipping, so a
		// same-database rollback would silently re-enable per-tick authoring.
		host.withTransaction(() => {
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(75, new Date().toISOString());
		});
	}
	if (current < 76) {
		// Record when a local operator lifted a work quarantine without proven
		// execution end (disowned or cutover-retired session via acceptUnprovenExit).
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(broker_quarantine_lifts)")
					.all()
					.map((row) => row.name),
			);
			if (columns.size > 0 && !columns.has("execution_end_unproven"))
				host.database.execute(
					"ALTER TABLE broker_quarantine_lifts ADD COLUMN execution_end_unproven INTEGER NOT NULL DEFAULT 0 CHECK(execution_end_unproven IN (0, 1))",
				);
			host.database
				.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
				.run(76, new Date().toISOString());
		});
	}
}
