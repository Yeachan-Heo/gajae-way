import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { runMigrations } from "../src/store/migrations";

test("v44 legacy fixture without lane_reports or work_attempt_runtime migrates safely", () => {
	const db = new Database(":memory:");
	try {
		db.exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT);
		CREATE TABLE monitors (monitor_id TEXT PRIMARY KEY);
		CREATE TABLE deliveries (delivery_id TEXT PRIMARY KEY);
		CREATE TABLE authored_outputs (event_id TEXT PRIMARY KEY, output_text TEXT NOT NULL, authored_at TEXT NOT NULL);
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
		CREATE TABLE broker_quarantine (kind TEXT, subject_id TEXT);
		CREATE TABLE monitors (monitor_id TEXT PRIMARY KEY);
		INSERT INTO monitors VALUES ('legacy');
		INSERT INTO monitors VALUES ('existing');
		CREATE TABLE deliveries (delivery_id TEXT PRIMARY KEY);
		CREATE TABLE authored_outputs (event_id TEXT PRIMARY KEY, output_text TEXT NOT NULL, authored_at TEXT NOT NULL);
		CREATE TABLE conversation_context (message_id TEXT PRIMARY KEY, origin_key TEXT NOT NULL, author_id TEXT, author_name TEXT, body TEXT NOT NULL, received_at TEXT NOT NULL, consumed_at TEXT);
		CREATE TABLE conversation_context_state (origin_key TEXT PRIMARY KEY, floor_row_id INTEGER NOT NULL DEFAULT 0);
		INSERT INTO conversation_context_state VALUES ('empty', 120);
		CREATE TABLE lane_jobs (job_id TEXT PRIMARY KEY, lane_key TEXT NOT NULL UNIQUE, branch TEXT NOT NULL, worktree_path TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('running','attempt_ended','awaiting_operator','awaiting_checks','stalled','done','aborted')), record_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
		CREATE TABLE work_journal (seq INTEGER PRIMARY KEY AUTOINCREMENT, entity TEXT NOT NULL, entity_key TEXT NOT NULL, event_type TEXT NOT NULL, row_json TEXT, recorded_at TEXT NOT NULL);`);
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

	const missing = new Database(":memory:");
	try {
		missing.exec(
			"CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT); INSERT INTO schema_migrations VALUES (54, 'before');",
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
		expect(missing.query("SELECT version FROM schema_migrations ORDER BY version").values()).toEqual([[54], [55]]);
	} finally {
		missing.close();
	}

	const existing = new Database(":memory:");
	try {
		existing.exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT);
		CREATE TABLE recall_snippets (id INTEGER PRIMARY KEY AUTOINCREMENT, origin_key TEXT NOT NULL, origin_ref_json TEXT NOT NULL, text TEXT NOT NULL, at TEXT NOT NULL);
		INSERT INTO schema_migrations VALUES (54, 'before');
		INSERT INTO recall_snippets (origin_key, origin_ref_json, text, at) VALUES ('origin', '{}', 'kept', 'now');`);
		migrate(existing);
		expect(existing.query("SELECT * FROM recall_snippets").all()).toEqual([
			{ id: 1, origin_key: "origin", origin_ref_json: "{}", text: "kept", at: "now", dedupe_key: null },
		]);
		expect(existing.query("SELECT version FROM schema_migrations WHERE version = 55").get()).toEqual({ version: 55 });
	} finally {
		existing.close();
	}
});
