import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { runMigrations } from "../src/store/migrations";

test("schema 70 applies cleanly to 19 historical quarantined work lanes", () => {
	const db = new Database(":memory:");
	try {
		db.exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
		INSERT INTO schema_migrations VALUES (64, 'before');
		CREATE TABLE broker_cutovers (
			id TEXT PRIMARY KEY, old_authority TEXT, target_authority TEXT NOT NULL UNIQUE,
			evidence TEXT NOT NULL, disposition TEXT NOT NULL, snapshot_json TEXT NOT NULL, created_at TEXT NOT NULL
		);
		INSERT INTO broker_cutovers VALUES ('cutover-1', NULL, 'target', 'evidence', 'quarantine', '{}', '2026-01-01T00:00:00.000Z');
		CREATE TABLE broker_quarantine (
			kind TEXT NOT NULL CHECK(kind IN ('inbound','work','monitor')), subject_id TEXT NOT NULL,
			cutover_id TEXT NOT NULL, PRIMARY KEY(kind, subject_id)
		);
		CREATE TRIGGER broker_quarantine_immutable_update BEFORE UPDATE ON broker_quarantine
		BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
		CREATE TRIGGER broker_quarantine_immutable_delete BEFORE DELETE ON broker_quarantine
		BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
		CREATE TABLE lane_jobs (
			job_id TEXT PRIMARY KEY, lane_key TEXT NOT NULL UNIQUE, branch TEXT NOT NULL, worktree_path TEXT NOT NULL,
			state TEXT NOT NULL, record_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
		);
		CREATE TRIGGER lane_jobs_quarantine_update BEFORE UPDATE ON lane_jobs
		WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
		BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
		CREATE TRIGGER lane_jobs_quarantine_delete BEFORE DELETE ON lane_jobs
		WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
		BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
		CREATE TABLE work_attempt_runtime (
			op_ref TEXT PRIMARY KEY, job_id TEXT NOT NULL, lane_key TEXT NOT NULL, session_id TEXT NOT NULL,
			version INTEGER NOT NULL, settled_at TEXT, delivery_id TEXT NOT NULL UNIQUE, record_json TEXT NOT NULL
		);
		CREATE TRIGGER work_attempt_runtime_quarantine_update BEFORE UPDATE ON work_attempt_runtime
		WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
		BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
		CREATE TRIGGER work_attempt_runtime_quarantine_delete BEFORE DELETE ON work_attempt_runtime
		WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
		BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;`);
		const ids: string[] = [];
		for (let i = 0; i < 19; i++) {
			const name = i === 18 ? "clawhip-pr374-fixforward" : `ch-historical-${i}`;
			const jobId = `lanejob-${Buffer.from(name, "utf8").toString("hex")}`;
			const state = i === 18 ? "awaiting_operator" : "attempt_ended";
			const endState = i === 18 ? "terminal_uncertain" : "completed";
			const record = {
				schemaVersion: 1,
				jobId,
				createdAt: "2026-10-07T00:00:00.000Z",
				updatedAt: "2026-10-07T01:00:00.000Z",
				state,
				lane: { branch: "HEAD", worktreePath: "/tmp/lane" },
				sessions: [`session-${i}`],
				attempts: [
					{
						opRef: `op-${i}`,
						sessionId: `session-${i}`,
						startedAt: "2026-10-07T00:00:00.000Z",
						endedAt: "2026-10-07T01:00:00.000Z",
						endState,
					},
				],
				checkpoints: [],
				stalledContinuations: 0,
				escalations: [],
			};
			ids.push(jobId);
			db.query(
				"INSERT INTO lane_jobs(job_id, lane_key, branch, worktree_path, state, record_json, created_at, updated_at) VALUES (?, ?, 'HEAD', '/tmp/lane', ?, ?, ?, ?)",
			).run(
				jobId,
				`work-${name}`,
				state,
				JSON.stringify(record),
				"2026-10-07T00:00:00.000Z",
				"2026-10-07T01:00:00.000Z",
			);
			db.query(
				"INSERT INTO work_attempt_runtime(op_ref, job_id, lane_key, session_id, version, settled_at, delivery_id, record_json) VALUES (?, ?, ?, ?, 0, ?, ?, '{}')",
			).run(`op-${i}`, jobId, `work-${name}`, `session-${i}`, "2026-10-07T01:00:00.000Z", `delivery-${i}`);
			db.query("INSERT INTO broker_quarantine(kind, subject_id, cutover_id) VALUES ('work', ?, 'cutover-1')").run(
				jobId,
			);
		}
		const before = db.query("SELECT kind, subject_id, cutover_id FROM broker_quarantine ORDER BY subject_id").all();
		runMigrations({
			database: { statement: (sql) => db.query(sql) as never, execute: (sql) => db.exec(sql) },
			schemaVersion: 64,
			instanceId: "test",
			withTransaction: (run) => db.transaction(run)(),
			assertNotQuarantined: () => {},
		});
		expect(db.query("SELECT version FROM schema_migrations ORDER BY version").values()).toEqual([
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
		expect(db.query("SELECT kind, subject_id, cutover_id FROM broker_quarantine ORDER BY subject_id").all()).toEqual(
			before,
		);
		expect(before).toHaveLength(19);
		expect(db.query("SELECT COUNT(*) AS count FROM broker_quarantine_lifts").get()).toEqual({ count: 0 });
		const triggers = db
			.query("SELECT name, sql FROM sqlite_master WHERE type = 'trigger' ORDER BY name")
			.all() as Array<{ name: string; sql: string }>;
		for (const name of ["broker_quarantine_immutable_update", "broker_quarantine_immutable_delete"])
			expect(triggers.find((trigger) => trigger.name === name)?.sql).toContain("immutable broker provenance");
		for (const name of [
			"lane_jobs_quarantine_update",
			"lane_jobs_quarantine_delete",
			"work_attempt_runtime_quarantine_update",
			"work_attempt_runtime_quarantine_delete",
		])
			expect(triggers.find((trigger) => trigger.name === name)?.sql).toContain("broker_quarantine_lifts");
		expect(() => db.query("UPDATE broker_quarantine SET cutover_id = 'rewritten'").run()).toThrow(
			"immutable broker provenance",
		);
		expect(() => db.query("DELETE FROM broker_quarantine").run()).toThrow("immutable broker provenance");
		db.query(
			"INSERT INTO broker_quarantine_lifts(kind, subject_id, quarantine_cutover_id, cutover_seq, reason, evidence, audit_key, lifted_by, lifted_at) VALUES ('work', ?, 'cutover-1', 1, 'reviewed', 'evidence', 'key', 'local-operator', 'now')",
		).run(ids[0]);
		db.query("UPDATE lane_jobs SET state = 'disposed' WHERE job_id = ?").run(ids[0]);
		expect(() => db.query("UPDATE lane_jobs SET state = 'disposed' WHERE job_id = ?").run(ids[1])).toThrow(
			"broker authority: quarantined",
		);
		expect(() => db.query("UPDATE broker_quarantine_lifts SET reason = 'rewritten'").run()).toThrow(
			"immutable broker provenance",
		);
		expect(() => db.query("DELETE FROM broker_quarantine_lifts").run()).toThrow("immutable broker provenance");
	} finally {
		db.close();
	}
});

test("schema 76 adds execution_end_unproven to broker_quarantine_lifts without breaking immutability", () => {
	const db = new Database(":memory:");
	try {
		db.exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
		INSERT INTO schema_migrations VALUES (75, 'before');
		CREATE TABLE broker_quarantine_lifts (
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
		CREATE TRIGGER broker_quarantine_lifts_immutable_update BEFORE UPDATE ON broker_quarantine_lifts
		BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
		CREATE TRIGGER broker_quarantine_lifts_immutable_delete BEFORE DELETE ON broker_quarantine_lifts
		BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;`);
		db.query(
			"INSERT INTO broker_quarantine_lifts(kind, subject_id, quarantine_cutover_id, cutover_seq, reason, evidence, audit_key, lifted_by, lifted_at) VALUES ('work', 'lanejob-existing', 'cutover-1', 1, 'reviewed', 'evidence', 'key-1', 'local-operator', '2026-12-22T00:00:00.000Z')",
		).run();
		runMigrations({
			database: { statement: (sql) => db.query(sql) as never, execute: (sql) => db.exec(sql) },
			schemaVersion: 75,
			instanceId: "test",
			withTransaction: (run) => db.transaction(run)(),
			assertNotQuarantined: () => {},
		});
		expect(db.query("SELECT version FROM schema_migrations ORDER BY version").values()).toEqual([[75], [76]]);
		expect(db.query("SELECT subject_id, execution_end_unproven FROM broker_quarantine_lifts").all()).toEqual([
			{ subject_id: "lanejob-existing", execution_end_unproven: 0 },
		]);
		db.query(
			"INSERT INTO broker_quarantine_lifts(kind, subject_id, quarantine_cutover_id, cutover_seq, reason, evidence, audit_key, lifted_by, lifted_at, execution_end_unproven) VALUES ('work', 'lanejob-unproven', 'cutover-1', 1, 'reviewed', 'evidence', 'key-2', 'local-operator', '2026-12-30T00:00:00.000Z', 1)",
		).run();
		expect(
			db.query("SELECT subject_id, execution_end_unproven FROM broker_quarantine_lifts ORDER BY lift_id").all(),
		).toEqual([
			{ subject_id: "lanejob-existing", execution_end_unproven: 0 },
			{ subject_id: "lanejob-unproven", execution_end_unproven: 1 },
		]);
		expect(() => db.query("UPDATE broker_quarantine_lifts SET execution_end_unproven = 0").run()).toThrow(
			"immutable broker provenance",
		);
		expect(() => db.query("DELETE FROM broker_quarantine_lifts").run()).toThrow("immutable broker provenance");
	} finally {
		db.close();
	}
});
