import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { workAttemptReportId } from "../src/store/groups/work";
import { runMigrations } from "../src/store/migrations";

test("v44 legacy fixture without lane_reports or work_attempt_runtime migrates safely", () => {
	const db = new Database(":memory:");
	try {
		db.exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT);
		CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
		CREATE TABLE monitors (monitor_id TEXT PRIMARY KEY);
		CREATE TABLE deliveries (delivery_id TEXT PRIMARY KEY);
		CREATE TABLE authored_outputs (event_id TEXT PRIMARY KEY, output_text TEXT NOT NULL, authored_at TEXT NOT NULL);
		CREATE TABLE monitor_events (event_id TEXT PRIMARY KEY, monitor_id TEXT NOT NULL, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, fired_at TEXT NOT NULL, stage TEXT NOT NULL, batch_id TEXT, dispatch_attempts INTEGER NOT NULL DEFAULT 0, skipped_by TEXT, updated_at TEXT NOT NULL, procedure_json TEXT);
		CREATE TABLE monitor_failures (event_id TEXT, session_id TEXT);
		CREATE TABLE monitor_slots (monitor_id TEXT NOT NULL, slot_at TEXT NOT NULL, event_id TEXT, PRIMARY KEY (monitor_id, slot_at));
		CREATE TABLE broker_owned_bindings (session_id TEXT, origin_key TEXT, epoch INTEGER);
		CREATE TABLE broker_operations (authority_key TEXT, operation TEXT, scope TEXT, state TEXT);
		CREATE TABLE lane_jobs (job_id TEXT PRIMARY KEY, lane_key TEXT NOT NULL UNIQUE, branch TEXT NOT NULL, worktree_path TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('running','attempt_ended','awaiting_operator','awaiting_checks','stalled','done','aborted','disposed')), record_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
		CREATE TABLE work_journal (seq INTEGER PRIMARY KEY AUTOINCREMENT, entity TEXT NOT NULL, entity_key TEXT NOT NULL, event_type TEXT NOT NULL, row_json TEXT, recorded_at TEXT NOT NULL);
		INSERT INTO schema_migrations(version, applied_at) VALUES (44, 'applied');
		INSERT INTO lane_jobs VALUES ('job-0', 'lane-0', 'work/test', '/tmp/test', 'done', '{}', 'created', 'updated');`);
		runMigrations({
			database: { statement: (sql) => db.query(sql) as never, execute: (sql) => db.exec(sql) },
			schemaVersion: 44,
			instanceId: "test",
			withTransaction: (run) => db.transaction(run)(),
			assertNotQuarantined: () => {},
		});
		expect(db.query("SELECT version FROM schema_migrations ORDER BY version").all()).toEqual([
			{ version: 44 },
			{ version: 45 },
			{ version: 46 },
			{ version: 47 },
			{ version: 48 },
			{ version: 49 },
			{ version: 50 },
			{ version: 51 },
			{ version: 52 },
			{ version: 53 },
			{ version: 54 },
			{ version: 55 },
			{ version: 56 },
			{ version: 57 },
			{ version: 59 },
			{ version: 60 },
			{ version: 61 },
			{ version: 62 },
			{ version: 63 },
			{ version: 64 },
			{ version: 65 },
			{ version: 66 },
			{ version: 67 },
			{ version: 68 },
			{ version: 69 },
			{ version: 70 },
			{ version: 71 },
			{ version: 72 },
			{ version: 73 },
			{ version: 74 },
			{ version: 75 },
			{ version: 76 },
		]);
		expect(db.query("SELECT job_id, record_json FROM lane_jobs").all()).toEqual([
			{ job_id: "job-0", record_json: "{}" },
		]);
	} finally {
		db.close();
	}
});

test("v44 disposition upgrade preserves lane rows and journal sequence with closed state constraints", () => {
	const db = new Database(":memory:");
	try {
		db.exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT);
		CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
		CREATE TABLE monitor_slots (monitor_id TEXT NOT NULL, slot_at TEXT NOT NULL, event_id TEXT, PRIMARY KEY (monitor_id, slot_at));
		CREATE TABLE broker_quarantine (kind TEXT, subject_id TEXT);
		CREATE TABLE monitor_failures (event_id TEXT, session_id TEXT);
		CREATE TABLE broker_owned_bindings (session_id TEXT, origin_key TEXT, epoch INTEGER);
		CREATE TABLE monitors (monitor_id TEXT PRIMARY KEY);
		INSERT INTO monitors VALUES ('legacy');
		INSERT INTO monitors VALUES ('existing');
		CREATE TABLE deliveries (delivery_id TEXT PRIMARY KEY);
		CREATE TABLE authored_outputs (event_id TEXT PRIMARY KEY, output_text TEXT NOT NULL, authored_at TEXT NOT NULL);
		CREATE TABLE conversation_context (message_id TEXT PRIMARY KEY, origin_key TEXT NOT NULL, author_id TEXT, author_name TEXT, body TEXT NOT NULL, received_at TEXT NOT NULL, consumed_at TEXT);
		CREATE TABLE conversation_context_state (origin_key TEXT PRIMARY KEY, floor_row_id INTEGER NOT NULL DEFAULT 0);
		INSERT INTO conversation_context_state VALUES ('empty', 120);
		CREATE TABLE lane_jobs (job_id TEXT PRIMARY KEY, lane_key TEXT NOT NULL UNIQUE, branch TEXT NOT NULL, worktree_path TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('running','attempt_ended','awaiting_operator','awaiting_checks','stalled','done','aborted')), record_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
		CREATE TABLE work_journal (seq INTEGER PRIMARY KEY AUTOINCREMENT, entity TEXT NOT NULL, entity_key TEXT NOT NULL, event_type TEXT NOT NULL, row_json TEXT, recorded_at TEXT NOT NULL);
		CREATE TABLE monitor_events (event_id TEXT PRIMARY KEY, monitor_id TEXT NOT NULL, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, fired_at TEXT NOT NULL, stage TEXT NOT NULL CHECK(stage IN ('admitted','batched','dispatched','authored','delivered','authored_no_delivery','failed','failed_no_retry','skipped','contract_unmet')), batch_id TEXT, dispatch_attempts INTEGER NOT NULL DEFAULT 0, skipped_by TEXT, updated_at TEXT NOT NULL, procedure_json TEXT);
		CREATE TABLE broker_operations (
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
		INSERT INTO monitor_events VALUES
			('event-pending', 'monitor-1', 'scheduled', '{"legacy":true}', 'fired', 'dispatched', 'batch-1', 2, NULL, 'updated', '{"steps":[]}'),
			('event-skipped', 'monitor-1', 'scheduled', '{"legacy":false}', 'earlier', 'skipped', NULL, 0, 'event-pending', 'updated', NULL);
		INSERT INTO broker_operations VALUES
			('authority-1', 'session.create', 'pending-scope', 'create-pending', '{"name":"pending"}', 'pending', NULL, 'created', NULL),
			('authority-1', 'session.create', 'complete-scope', 'create-complete', '{"name":"complete"}', 'complete', '{"sessionId":"session-1"}', 'created', 'completed'),
			('authority-1', 'session.close_if_idle', 'idle-scope', 'close-pending', '{"sessionId":"session-1"}', 'pending', NULL, 'created', NULL);`);
		const states = ["running", "attempt_ended", "awaiting_operator", "awaiting_checks", "stalled", "done", "aborted"];
		for (const [index, state] of states.entries()) {
			db.query("INSERT INTO lane_jobs VALUES (?, ?, 'work/test', '/tmp/test', ?, '{}', 'created', 'updated')").run(
				`job-${index}`,
				`lane-${index}`,
				state,
			);
			db.query(
				"INSERT INTO work_journal (entity,entity_key,event_type,row_json,recorded_at) VALUES ('lane_job', ?, ?, '{}', 'recorded')",
			).run(`job-${index}`, `lane_job_${state}`);
		}
		db.exec(
			"INSERT INTO work_journal VALUES (99, 'lane_job', 'pruned', 'baseline', '{}', 'old'); DELETE FROM work_journal WHERE seq = 99",
		);
		const lanes = db.query("SELECT * FROM lane_jobs ORDER BY job_id").all();
		const events = db.query("SELECT * FROM work_journal ORDER BY seq").all();
		const monitorEvents = db.query<Record<string, unknown>, []>("SELECT * FROM monitor_events ORDER BY event_id").all();
		const brokerOperations = db.query("SELECT * FROM broker_operations ORDER BY operation, scope").all();
		runMigrations({
			database: { statement: (sql) => db.query(sql) as never, execute: (sql) => db.exec(sql) },
			schemaVersion: 43,
			instanceId: "test",
			withTransaction: (run) => db.transaction(run)(),
			assertNotQuarantined: () => {},
		});
		expect(
			db.query("SELECT version FROM schema_migrations WHERE version BETWEEN 44 AND 49 ORDER BY version").values(),
		).toEqual([[44], [45], [46], [47], [48], [49]]);
		expect(db.query("SELECT publication_json FROM monitors WHERE monitor_id = 'legacy'").get()).toEqual({
			publication_json: null,
		});
		expect(db.query("SELECT change_only_policy FROM monitors WHERE monitor_id = 'existing'").get()).toEqual({
			change_only_policy: 0,
		});
		expect(db.query("SELECT * FROM lane_jobs ORDER BY job_id").all()).toEqual(lanes);
		expect(db.query("SELECT * FROM work_journal ORDER BY seq").all()).toEqual(events);
		expect(db.query("SELECT * FROM monitor_events ORDER BY event_id").all()).toEqual(
			monitorEvents.map((event) => ({
				...event,
				session_origin_key: null,
				escalation_epoch: null,
				retry_budget_generation: 0,
			})),
		);
		expect(db.query("SELECT * FROM broker_operations ORDER BY operation, scope").all()).toEqual(brokerOperations);

		expect(
			db
				.query(
					"SELECT scope FROM broker_operations INDEXED BY broker_operations_pending_session_create_scope WHERE operation = 'session.create' AND state = 'pending'",
				)
				.all(),
		).toEqual([{ scope: "pending-scope" }]);
		// With all context pruned, v45 must still advance past the floor independently of the journal.
		db.exec(
			"INSERT INTO conversation_context (message_id, origin_key, body, received_at) VALUES ('new', 'empty', 'hello', 'now')",
		);
		expect(db.query("SELECT context_row_id FROM conversation_context").get()).toEqual({ context_row_id: 121 });
		db.exec("UPDATE lane_jobs SET state = 'disposed' WHERE job_id = 'job-0'");
		db.exec(
			"INSERT INTO work_journal (entity,entity_key,event_type,row_json,recorded_at) VALUES ('lane_job','job-0','lane_job_disposed','{}','disposed')",
		);
		expect(db.query("SELECT MAX(seq) AS seq FROM work_journal").get()).toEqual({ seq: 100 });
		expect(() => db.exec("UPDATE lane_jobs SET state = 'unknown'")).toThrow();
		expect(() => db.exec("UPDATE work_journal SET event_type = 'unknown'")).toThrow();
		db.exec("INSERT INTO broker_quarantine VALUES ('work', 'job-0')");
		expect(() => db.exec("DELETE FROM lane_jobs WHERE job_id = 'job-0'")).toThrow("quarantined");
	} finally {
		db.close();
	}
});

test("v55 creates a missing recall table and adds dedupe_key to an existing one", () => {
	const migrate = (db: Database) =>
		runMigrations({
			database: { statement: (sql) => db.query(sql) as never, execute: (sql) => db.exec(sql) },
			schemaVersion: 54,
			instanceId: "test",
			withTransaction: (run) => db.transaction(run)(),
			assertNotQuarantined: () => {},
		});
	const schema54Support = `CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
		CREATE TABLE monitor_slots (monitor_id TEXT NOT NULL, slot_at TEXT NOT NULL, event_id TEXT, PRIMARY KEY (monitor_id, slot_at));
		CREATE TABLE monitor_events (event_id TEXT PRIMARY KEY, monitor_id TEXT NOT NULL, event_type TEXT NOT NULL, fired_at TEXT NOT NULL, stage TEXT NOT NULL, updated_at TEXT NOT NULL);
		CREATE TABLE monitor_failures (event_id TEXT, session_id TEXT);
		CREATE TABLE broker_owned_bindings (session_id TEXT, origin_key TEXT, epoch INTEGER);
		CREATE TABLE broker_operations (authority_key TEXT NOT NULL, operation TEXT NOT NULL, scope TEXT NOT NULL, operation_ref TEXT NOT NULL, request_json TEXT NOT NULL, state TEXT NOT NULL, result_json TEXT, created_at TEXT NOT NULL, completed_at TEXT);`;

	const missing = new Database(":memory:");
	try {
		missing.exec(
			`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT); INSERT INTO schema_migrations VALUES (54, 'before'); ${schema54Support}`,
		);
		migrate(missing);
		const columns = missing
			.query("PRAGMA table_info(recall_snippets)")
			.all()
			.map((row) => (row as { name: string }).name);
		expect(columns).toEqual(["id", "origin_key", "origin_ref_json", "text", "at", "dedupe_key"]);
		expect(
			missing
				.query("SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'recall_snippets_dedupe_key'")
				.get(),
		).toEqual({ name: "recall_snippets_dedupe_key" });
		missing
			.query("INSERT INTO recall_snippets (origin_key, origin_ref_json, text, at, dedupe_key) VALUES (?, ?, ?, ?, ?)")
			.run("origin", "{}", "first", "now", "key");
		expect(() =>
			missing
				.query("INSERT INTO recall_snippets (origin_key, origin_ref_json, text, at, dedupe_key) VALUES (?, ?, ?, ?, ?)")
				.run("origin", "{}", "second", "now", "key"),
		).toThrow();
		expect(missing.query("SELECT version FROM schema_migrations ORDER BY version").values()).toEqual([
			[54],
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
		missing.close();
	}

	const existing = new Database(":memory:");
	try {
		existing.exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT);
		CREATE TABLE recall_snippets (id INTEGER PRIMARY KEY AUTOINCREMENT, origin_key TEXT NOT NULL, origin_ref_json TEXT NOT NULL, text TEXT NOT NULL, at TEXT NOT NULL);
		INSERT INTO schema_migrations VALUES (54, 'before');
		INSERT INTO recall_snippets (origin_key, origin_ref_json, text, at) VALUES ('origin', '{}', 'kept', 'now');
		${schema54Support}`);
		migrate(existing);
		expect(existing.query("SELECT * FROM recall_snippets").all()).toEqual([
			{ id: 1, origin_key: "origin", origin_ref_json: "{}", text: "kept", at: "now", dedupe_key: null },
		]);
		expect(
			existing.query("SELECT version FROM schema_migrations WHERE version >= 55 ORDER BY version").values(),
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
		existing.close();
	}
});

test("a dev-56 database upgrades to the latest schema with lane report owner persistence without synthetic 58 rows", () => {
	const db = new Database(":memory:");
	try {
		db.exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT);
		CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
		CREATE TABLE monitor_slots (monitor_id TEXT NOT NULL, slot_at TEXT NOT NULL, event_id TEXT, PRIMARY KEY (monitor_id, slot_at));
		CREATE TABLE lane_reports (
			report_id TEXT PRIMARY KEY, parent_name TEXT NOT NULL, child_name TEXT NOT NULL,
			child_op_ref TEXT NOT NULL, body TEXT NOT NULL, root_json TEXT, state TEXT NOT NULL,
			claim_kind TEXT, claim_ref TEXT, claim_target_op_ref TEXT, claim_seq INTEGER NOT NULL,
			hold_reason TEXT, consumed_op_ref TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
		);
		INSERT INTO schema_migrations VALUES (56, 'before');
		INSERT INTO lane_reports VALUES ('lane-report-${"a".repeat(64)}', 'parent', 'child', 'gw-child', 'body', NULL, 'pending', NULL, NULL, NULL, 0, NULL, NULL, 'now', 'now');`);
		runMigrations({
			database: { statement: (sql) => db.query(sql) as never, execute: (sql) => db.exec(sql) },
			schemaVersion: 56,
			instanceId: "test",
			withTransaction: (run) => db.transaction(run)(),
			assertNotQuarantined: () => {},
		});
		expect(db.query("SELECT report_id, owner_json FROM lane_reports").all()).toEqual([
			{ report_id: `lane-report-${"a".repeat(64)}`, owner_json: null },
		]);
		expect(db.query("SELECT version FROM schema_migrations ORDER BY version").values()).toEqual([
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
		db.close();
	}
});

test("v60 reconciles legacy pending work-lane reports against disposed-source provenance", () => {
	const db = new Database(":memory:");
	try {
		db.exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT);
		INSERT INTO schema_migrations VALUES (59, 'before');
		CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
		CREATE TABLE broker_quarantine (kind TEXT NOT NULL, subject_id TEXT NOT NULL, cutover_id TEXT NOT NULL, PRIMARY KEY(kind, subject_id));
		CREATE TABLE lane_jobs (job_id TEXT PRIMARY KEY, state TEXT NOT NULL, record_json TEXT NOT NULL);
		CREATE TABLE work_attempt_runtime (job_id TEXT NOT NULL, op_ref TEXT NOT NULL);
		CREATE TABLE inbound_messages (
			message_id TEXT PRIMARY KEY,
			source TEXT NOT NULL,
			state TEXT NOT NULL,
			turn_state TEXT,
			send_attempted_at TEXT
		);`);
		const disposedAttemptId = workAttemptReportId("test", "job-disposed", "gw-op-disposed");
		const liveAttemptId = workAttemptReportId("test", "job-live", "gw-op-live");
		const syntheticId = `lane-report-${"a".repeat(64)}`;
		const accountId = "platform-for-test";
		db.query("INSERT INTO lane_jobs VALUES (?, 'disposed', '{}')").run("job-disposed");
		db.query("INSERT INTO lane_jobs VALUES (?, 'running', '{}')").run("job-live");
		db.query("INSERT INTO work_attempt_runtime VALUES (?, ?)").run("job-disposed", "gw-op-disposed");
		db.query("INSERT INTO work_attempt_runtime VALUES (?, ?)").run("job-live", "gw-op-live");
		for (const id of [disposedAttemptId, liveAttemptId, syntheticId, accountId])
			db.query("INSERT INTO inbound_messages VALUES (?, 'lane_report', 'pending', NULL, NULL)").run(id);
		runMigrations({
			database: { statement: (sql) => db.query(sql) as never, execute: (sql) => db.exec(sql) },
			schemaVersion: 59,
			instanceId: "test",
			withTransaction: (run) => db.transaction(run)(),
			assertNotQuarantined: () => {},
		});
		expect(
			(db.query("SELECT key, value FROM meta ORDER BY key").all() as Array<{ key: string; value: string }>).sort(
				(left, right) => left.key.localeCompare(right.key),
			),
		).toEqual(
			[
				{ key: `lane-report-source:${disposedAttemptId}`, value: "job-disposed" },
				{ key: `lane-report-source:${liveAttemptId}`, value: "job-live" },
			].sort((left, right) => left.key.localeCompare(right.key)),
		);
		expect(
			(
				db.query("SELECT message_id, state, turn_state FROM inbound_messages ORDER BY message_id").all() as Array<{
					message_id: string;
				}>
			).sort((left, right) => left.message_id.localeCompare(right.message_id)),
		).toEqual(
			[
				{ message_id: disposedAttemptId, state: "done", turn_state: null },
				{ message_id: liveAttemptId, state: "pending", turn_state: null },
				{ message_id: syntheticId, state: "pending", turn_state: null },
				{ message_id: accountId, state: "pending", turn_state: null },
			].sort((left, right) => left.message_id.localeCompare(right.message_id)),
		);
		expect(db.query("SELECT kind, subject_id, cutover_id FROM broker_quarantine").all()).toEqual([
			{ kind: "inbound", subject_id: syntheticId, cutover_id: "lane-report-source-reconcile" },
		]);
		expect(db.query("SELECT version FROM schema_migrations ORDER BY version").values()).toEqual([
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
		db.close();
	}
});

test("a dev-60 database upgrades to the latest schema with requester answers and delivery coordinator provenance", () => {
	const db = new Database(":memory:");
	try {
		db.exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT);
		INSERT INTO schema_migrations VALUES (55, 'dev'), (56, 'dev'), (57, 'dev'), (59, 'dev'), (60, 'dev');
		CREATE TABLE deliveries (delivery_id TEXT PRIMARY KEY, turn_id TEXT NOT NULL);`);
		runMigrations({
			database: { statement: (sql) => db.query(sql) as never, execute: (sql) => db.exec(sql) },
			schemaVersion: 60,
			instanceId: "test",
			withTransaction: (run) => db.transaction(run)(),
			assertNotQuarantined: () => {},
		});
		expect(db.query("SELECT version FROM schema_migrations WHERE version >= 55 ORDER BY version").values()).toEqual([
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
		expect(
			db
				.query("PRAGMA table_info(requester_answers)")
				.all()
				.map((row) => (row as { name: string }).name),
		).toEqual(["request_id", "origin_key", "state", "created_at", "next_check_at", "delivery_id", "record_json"]);
		expect(
			db
				.query("PRAGMA table_info(deliveries)")
				.all()
				.map((row) => (row as { name: string }).name),
		).toContain("coordinator_origin_key");
		expect(
			db
				.query(
					"SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'requester_answers' AND name NOT LIKE 'sqlite_%' ORDER BY name",
				)
				.values(),
		).toEqual([["requester_answers_delivery"], ["requester_answers_due"], ["requester_answers_origin"]]);
		expect(
			db.query("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'requester_answer_links'").get(),
		).toEqual({ name: "requester_answer_links" });
	} finally {
		db.close();
	}
});
