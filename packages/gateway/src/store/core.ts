import { Database } from "bun:sqlite";
import { lstatSync } from "node:fs";
import { mkdir } from "node:fs/promises";
import { dirname } from "node:path";
import { isSqliteJournalMode, SQLITE_JOURNAL_MODES, type SqliteJournalMode } from "@gajae-gateway/protocol";
import { parseLaneJobRecord } from "@gajae-gateway/subsession";
import { withMainThreadOperation } from "../main-thread-activity";
import { BrokerAuthorityError, DatabaseStartupError } from "./errors";
import { BindingsGroup, type BrokerAuthority } from "./groups/bindings";
import { WorkAttemptStateError, WorkGroup } from "./groups/work";
import { LATEST_SCHEMA_VERSION, type MigrationStatement, runMigrations } from "./migrations";
import { collectOpenWork as collectOpenWorkReport, type OpenWorkRows, type OpenWorkScope } from "./open-work";
import type { OwnedTable, OwnerGroup } from "./ownership";
import { TABLE_OWNER } from "./ownership";
import { classifySql } from "./sql-classify";
import { mintWriteTx, StoreOwnershipError, StoreTransactionError, type WriteTx, writeTxStore } from "./tx";

type RawStatement = ReturnType<Database["query"]>;

export interface StoreOpenOptions {
	readonly canonicalAgentDir?: string;
	readonly authority?: BrokerAuthority;
	readonly backupsDir?: string;
	readonly journalMode?: SqliteJournalMode;
}

export interface GroupStatement extends Omit<RawStatement, "all" | "get" | "run"> {
	all(...params: Parameters<RawStatement["all"]>): ReturnType<RawStatement["all"]>;
	allWithWrite(tx: WriteTx, ...params: Parameters<RawStatement["all"]>): ReturnType<RawStatement["all"]>;
	get(...params: Parameters<RawStatement["get"]>): ReturnType<RawStatement["get"]>;
	getWithWrite(tx: WriteTx, ...params: Parameters<RawStatement["get"]>): ReturnType<RawStatement["get"]>;
	run(tx: WriteTx, ...params: Parameters<RawStatement["run"]>): ReturnType<RawStatement["run"]>;
}

export interface GroupDb {
	prepare(sql: string): GroupStatement;
	query(sql: string): GroupStatement;
}

const AUTHORITY_CENSUS_TABLES = [
	"sessions",
	"deliveries",
	"recall_snippets",
	"meta",
	"memory_intents",
	"monitors",
	"monitor_events",
	"authored_outputs",
	"inbound_messages",
	"thread_mutes",
	"cross_session_watches",
	"conversation_context",
	"lane_jobs",
	"monitor_failures",
	"monitor_first_attempt_bind_observations",
	"monitor_slots",
	"dispatch_leases",
	"conversation_context_state",
	"conversation_model",
	"session_tail_cursors",
	"work_attempt_runtime",
	"work_queue",
	"work_queue_limit",
	"lane_reports",
	"requester_answers",
	"requester_answer_links",
	"broker_owned_bindings",
	"broker_tail_cursors",
	"broker_retired_sessions",
	"broker_quarantine",
	"broker_cutovers",
	"broker_operations",
] as const;

const HIGH_SCALE_SQLITE_PRAGMAS =
	"PRAGMA busy_timeout = 5000; PRAGMA synchronous = NORMAL; PRAGMA journal_size_limit = 67108864; PRAGMA cache_size = -65536; PRAGMA temp_store = MEMORY; PRAGMA mmap_size = 268435456; PRAGMA wal_autocheckpoint = 4000; PRAGMA analysis_limit = 1000;";
const READONLY_SQLITE_PRAGMAS =
	"PRAGMA busy_timeout = 5000; PRAGMA cache_size = -65536; PRAGMA temp_store = MEMORY; PRAGMA mmap_size = 268435456;";
const GROUP_STATEMENT_CACHE_LIMIT = 512;

export class StoreCore {
	readonly #database: Database;
	readonly #backupsDir: string | undefined;
	#closed = false;
	readonly #work: WorkGroup;
	readonly #groupDbs = new Map<OwnerGroup, GroupDb>();
	#serial = 0;
	#active: WriteTx | undefined;

	private constructor(database: Database, backupsDir?: string) {
		this.#database = database;
		this.#backupsDir = backupsDir;
		this.#work = new WorkGroup(this);
	}

	static async open(path: string, options: StoreOpenOptions = {}): Promise<StoreCore> {
		const journalMode = options.journalMode ?? "WAL";
		if (!isSqliteJournalMode(journalMode))
			throw new TypeError(`sqlite.journalMode must be one of ${SQLITE_JOURNAL_MODES.join(", ")}`);
		await mkdir(dirname(path), { recursive: true, mode: 0o700 });
		const database = new Database(path);
		const core = new StoreCore(database, options.backupsDir);
		try {
			const actualJournalMode = database
				.query<{ journal_mode: string }, []>(`PRAGMA journal_mode = ${journalMode}`)
				.get()?.journal_mode;
			if (actualJournalMode !== journalMode.toLowerCase() && !(path === ":memory:" && actualJournalMode === "memory"))
				throw new Error(
					`SQLite journal_mode is ${actualJournalMode ?? "unknown"}, expected ${journalMode.toLowerCase()}`,
				);
			database.exec(HIGH_SCALE_SQLITE_PRAGMAS);
			database.exec(
				"CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL); CREATE TABLE IF NOT EXISTS broker_authority (singleton INTEGER PRIMARY KEY CHECK(singleton = 1), authority_key TEXT NOT NULL);",
			);
			if (options.authority !== undefined) core.assertInitialAuthority(options.authority);
			else if (options.canonicalAgentDir !== undefined) core.assertInitialAuthority(options.canonicalAgentDir);
			withMainThreadOperation("sqlite.migrate", () => core.migrate());
			const quickDetail = core.quickCheckDetail();
			if (quickDetail !== "ok")
				throw new DatabaseStartupError("integrity_check_failed", `SQLite quick_check failed: ${quickDetail}`);
			core.enableAutoVacuum();
			return core;
		} catch (error) {
			core.close();
			throw error;
		}
	}

	static async openReadonly(path: string): Promise<StoreCore> {
		const database = new Database(path, { readonly: true });
		try {
			database.exec(READONLY_SQLITE_PRAGMAS);
		} catch {
			// Best-effort read pragmas; readonly connections may reject pragmas on locked/special paths.
		}
		return new StoreCore(database);
	}

	static async openAdministrative(path: string): Promise<StoreCore> {
		const info = lstatSync(path);
		if (!info.isFile() || info.isSymbolicLink())
			throw new DatabaseStartupError("schema_mismatch", `database path is not a regular file: ${path}`);
		const database = new Database(path);
		const core = new StoreCore(database);
		try {
			database.exec(HIGH_SCALE_SQLITE_PRAGMAS);
			if (core.schemaVersion !== LATEST_SCHEMA_VERSION)
				throw new DatabaseStartupError(
					"schema_mismatch",
					`database schema ${core.schemaVersion} does not match ${LATEST_SCHEMA_VERSION}`,
				);
			const detail = core.quickCheckDetail();
			if (detail !== "ok") throw new DatabaseStartupError("quick_check_failed", `SQLite quick_check failed: ${detail}`);
			return core;
		} catch (error) {
			core.close();
			throw error;
		}
	}

	get schemaVersion(): number {
		try {
			return (
				this.#database
					.query<{ version: number }, []>("SELECT COALESCE(MAX(version), 0) AS version FROM schema_migrations")
					.get()?.version ?? 0
			);
		} catch (error) {
			if ((error as Error).message.includes("no such table: schema_migrations")) return 0;
			throw error;
		}
	}

	getJournalMode(): string {
		return this.#database.query<{ journal_mode: string }, []>("PRAGMA journal_mode").get()?.journal_mode ?? "unknown";
	}

	schemaMigrationAppliedAt(version: number): string | undefined {
		return this.#database
			.query<{ applied_at: string }, [number]>("SELECT applied_at FROM schema_migrations WHERE version = ?")
			.get(version)?.applied_at;
	}

	get instanceId(): string {
		const row = this.#database
			.query<{ value: string }, [string]>("SELECT value FROM meta WHERE key = ?")
			.get("instance_id");
		if (!row) throw new DatabaseStartupError("integrity_check_failed", "meta.instance_id missing after migration");
		return row.value;
	}

	transaction<T>(operation: (tx: WriteTx) => T): T {
		if (this.#active !== undefined) throw new StoreTransactionError("nested");
		if (operation.constructor.name === "AsyncFunction") throw new StoreTransactionError("async_callback");

		this.#database.exec("BEGIN IMMEDIATE");
		let began = true;
		const tx = mintWriteTx(this, ++this.#serial);
		this.#active = tx;
		try {
			const result = operation(tx);
			if (isThenable(result)) {
				this.#database.exec("ROLLBACK");
				began = false;
				throw new StoreTransactionError("async_callback");
			}
			this.#database.exec("COMMIT");
			began = false;
			return result;
		} catch (error) {
			if (began) {
				try {
					this.#database.exec("ROLLBACK");
				} catch {
					// Preserve the callback or commit error; the active token is cleared below.
				}
			}
			throw error;
		} finally {
			this.#active = undefined;
		}
	}

	assertActive(tx: WriteTx): void {
		const store = writeTxStore(tx);
		if (store === undefined) throw new StoreTransactionError("inactive_tx");
		if (store !== this) throw new StoreTransactionError("foreign_store");
		if (this.#active !== tx) throw new StoreTransactionError("inactive_tx");
	}

	groupDb(group: OwnerGroup): GroupDb {
		const existing = this.#groupDbs.get(group);
		if (existing) return existing;
		const statements = new Map<string, GroupStatement>();
		const prepare = (sql: string): GroupStatement => {
			const cached = statements.get(sql);
			if (cached) return cached;
			const classification = classifySql(sql);
			if (!classification) throw new StoreOwnershipError({ reason: "unclassified" });
			if (classification.kind === "write" && TABLE_OWNER[classification.table as keyof typeof TABLE_OWNER] !== group)
				throw new StoreOwnershipError({ reason: "not_owner", group, table: classification.table });
			const statement = this.#database.query(sql);
			const isWrite = classification.kind === "write";
			const wrapped = {
				all: (...params: Parameters<RawStatement["all"]>) => {
					if (isWrite) throw new StoreTransactionError("inactive_tx");
					return statement.all(...params);
				},
				allWithWrite: (tx: WriteTx, ...params: Parameters<RawStatement["all"]>) => {
					this.assertActive(tx);
					return statement.all(...params);
				},
				get: (...params: Parameters<RawStatement["get"]>) => {
					if (isWrite) throw new StoreTransactionError("inactive_tx");
					return statement.get(...params);
				},
				getWithWrite: (tx: WriteTx, ...params: Parameters<RawStatement["get"]>) => {
					this.assertActive(tx);
					return statement.get(...params);
				},
				run: (tx: WriteTx, ...params: Parameters<RawStatement["run"]>) => {
					this.assertActive(tx);
					return statement.run(...params);
				},
			} as GroupStatement;
			if (statements.size >= GROUP_STATEMENT_CACHE_LIMIT) {
				const oldest = statements.keys().next().value;
				if (oldest !== undefined) statements.delete(oldest);
			}
			statements.set(sql, wrapped);
			return wrapped;
		};
		const db = Object.freeze({ prepare, query: prepare });
		this.#groupDbs.set(group, db);
		return db;
	}

	metaGet(key: string): string | undefined {
		return this.#database.query<{ value: string }, [string]>("SELECT value FROM meta WHERE key = ?").get(key)?.value;
	}

	metaKeysInRange(start: string, end: string): string[] {
		return this.#database
			.query<{ key: string }, [string, string]>("SELECT key FROM meta WHERE key >= ? AND key < ?")
			.all(start, end)
			.map((row) => row.key);
	}

	metaDeleteRange(tx: WriteTx, start: string, end: string): void {
		this.assertActive(tx);
		this.#database.query("DELETE FROM meta WHERE key >= ? AND key < ?").run(start, end);
	}

	metaInsert(key: string, value: string): boolean {
		return (
			this.#database.query("INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING").run(key, value)
				.changes > 0
		);
	}

	metaSet(key: string, value: string): void {
		this.#database
			.query("INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value")
			.run(key, value);
	}

	metaDelete(key: string): void {
		this.#database.query("DELETE FROM meta WHERE key = ?").run(key);
	}

	writeBackup(path: string): void {
		withMainThreadOperation("sqlite.vacuum_into", () => {
			this.#database.query("VACUUM INTO ?").run(path);
		});
	}

	integrityCheckDetail(): string {
		return withMainThreadOperation(
			"sqlite.integrity_check",
			() =>
				this.#database.query<{ integrity_check: string }, []>("PRAGMA integrity_check").get()?.integrity_check ??
				"unknown",
		);
	}

	integrityCheck(): void {
		const detail = this.integrityCheckDetail();
		if (detail !== "ok")
			throw new DatabaseStartupError("integrity_check_failed", `SQLite integrity_check failed: ${detail}`);
	}

	quickCheckDetail(): string {
		return withMainThreadOperation("sqlite.quick_check", () => {
			const rows = this.#database.query<{ quick_check: string }, []>("PRAGMA quick_check").all();
			return rows.length === 0 ? "unknown" : rows.map((row) => row.quick_check).join("; ");
		});
	}

	tableHasRows(table: OwnedTable): boolean {
		const exists = this.#database
			.query<{ name: string }, [string]>("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
			.get(table);
		if (!exists) return false;
		const where = table === "meta" ? " WHERE key <> 'instance_id'" : "";
		return this.#database.query(`SELECT 1 FROM ${table}${where} LIMIT 1`).get() !== null;
	}

	tableRowCounts(): Readonly<Record<string, number>> {
		return withMainThreadOperation("sqlite.table_row_counts", () => {
			const tables = this.#database
				.query<{ name: string }, []>(
					"SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
				)
				.all();
			const counts: Record<string, number> = {};
			for (const { name } of tables) {
				const identifier = `"${name.replaceAll('"', '""')}"`;
				counts[name] =
					this.#database.query<{ count: number }, []>(`SELECT COUNT(*) AS count FROM ${identifier}`).get()?.count ?? 0;
			}
			return counts;
		});
	}

	getPageCount(): number {
		return this.#database.query<{ page_count: number }, []>("PRAGMA page_count").get()?.page_count ?? 0;
	}

	getFreelistCount(): number {
		return this.#database.query<{ freelist_count: number }, []>("PRAGMA freelist_count").get()?.freelist_count ?? 0;
	}

	getPageSize(): number {
		return this.#database.query<{ page_size: number }, []>("PRAGMA page_size").get()?.page_size ?? 4096;
	}

	enableAutoVacuum(): void {
		const currentAutoVacuum =
			this.#database.query<{ auto_vacuum: number }, []>("PRAGMA auto_vacuum").get()?.auto_vacuum ?? 0;

		if (currentAutoVacuum === 2) return; // Already INCREMENTAL

		const pagesBefore = this.getPageCount();
		const startMs = Date.now();

		try {
			// Converting an existing file requires VACUUM after changing the pragma.
			withMainThreadOperation("sqlite.auto_vacuum_conversion", () =>
				this.#database.exec("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;"),
			);
			const mode = this.#database.query<{ auto_vacuum: number }, []>("PRAGMA auto_vacuum").get()?.auto_vacuum;
			if (mode !== 2) throw new Error(`unexpected auto_vacuum mode: ${mode ?? "unknown"}`);
			if (pagesBefore > 1) {
				console.info(
					JSON.stringify({
						store_auto_vacuum_enabled: {
							pages_before: pagesBefore,
							pages_after: this.getPageCount(),
							ms: Date.now() - startMs,
						},
					}),
				);
			}
		} catch (error) {
			console.warn(`store_auto_vacuum_conversion_failed: ${error instanceof Error ? error.message : String(error)}`);
		}
	}

	maintain(): void {
		withMainThreadOperation("sqlite.maintain", () => {
			this.#database.exec("PRAGMA wal_checkpoint(PASSIVE); PRAGMA optimize;");

			const pageCount = this.getPageCount();
			const freelistCount = this.getFreelistCount();

			if (pageCount > 0 && freelistCount / pageCount > 0.25) {
				const pagesBeforeVacuum = freelistCount;
				// Run incremental_vacuum with bounded N (e.g. 4096 pages)
				withMainThreadOperation("sqlite.incremental_vacuum", () =>
					this.#database.exec("PRAGMA incremental_vacuum(4096);"),
				);
				const pagesAfterVacuum = this.getFreelistCount();
				const freedPages = pagesBeforeVacuum - pagesAfterVacuum;

				if (freedPages > 0) {
					console.info(JSON.stringify({ store_incremental_vacuum: { freed_pages: freedPages } }));
				}
			}
		});
	}

	collectOpenWork(scope: OpenWorkScope) {
		return collectOpenWorkReport(
			{
				readOpenWorkRows: (requestedScope) => this.readOpenWorkRows(requestedScope),
				workAttemptGet: (opRef) => this.#work.workAttemptGet(opRef),
			},
			{ scope },
		);
	}

	readOpenWorkRows(scope: OpenWorkScope): OpenWorkRows {
		const quarantine = (kind: string, table: string, id: string): string => {
			if (scope === "all") return "1 = 1";
			const exists = scope === "quarantined" ? "EXISTS" : "NOT EXISTS";
			return `${exists} (SELECT 1 FROM broker_quarantine q WHERE q.kind = '${kind}' AND q.subject_id = ${table}.${id})`;
		};
		const read = <T>(sql: string): T[] => {
			try {
				return this.#database.query<T, []>(sql).all();
			} catch (error) {
				if ((error as Error).message.includes("no such table:")) return [];
				throw error;
			}
		};
		const work = this.#work.readOpenWorkRows(scope);
		return {
			inbound: read<OpenWorkRows["inbound"][number]>(
				`SELECT message_id, origin_key, origin_ref_json, body, source, state, turn_role, turn_state, turn_op_ref, bound_session_id, received_at, (SELECT cutover_id FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = inbound_messages.message_id) AS cutover_id FROM inbound_messages WHERE (state <> 'done' OR turn_state IN ('bound','accepted')) AND ${quarantine("inbound", "inbound_messages", "message_id")} ORDER BY received_at, message_id`,
			),
			...work,
			queued: read<OpenWorkRows["queued"][number]>(
				`SELECT w.id, w.name, w.conversation_origin_key, w.text, q.cutover_id
				FROM work_queue w LEFT JOIN broker_quarantine q ON q.kind = 'work' AND q.subject_id = 'queue:' || w.id
				WHERE w.state = 'queued' AND ${scope === "all" ? "1 = 1" : scope === "quarantined" ? "q.cutover_id IS NOT NULL" : "q.cutover_id IS NULL"}
				ORDER BY w.created_at, w.rowid`,
			),
			monitors: read<OpenWorkRows["monitors"][number]>(
				`SELECT monitor_events.event_id, monitor_events.monitor_id, monitors.name AS monitor_name, monitor_events.event_type, monitor_events.stage, monitor_events.batch_id, monitor_events.fired_at, (SELECT cutover_id FROM broker_quarantine q WHERE q.kind = 'monitor' AND q.subject_id = monitor_events.event_id) AS cutover_id FROM monitor_events LEFT JOIN monitors ON monitors.monitor_id = monitor_events.monitor_id WHERE monitor_events.stage NOT IN ('delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet') AND ${quarantine("monitor", "monitor_events", "event_id")} ORDER BY monitor_events.fired_at, monitor_events.event_id`,
			),
		};
	}

	assertNotQuarantined(kind: string, id: string): void {
		if (this.#database.query("SELECT 1 FROM broker_quarantine WHERE kind = ? AND subject_id = ?").get(kind, id))
			throw new BrokerAuthorityError("quarantined");
	}

	get closed(): boolean {
		return this.#closed;
	}

	close(): void {
		this.#closed = true;
		this.#database.close();
	}

	migrate(): void {
		const core = this;
		runMigrations({
			database: {
				statement: <T = unknown>(sql: string) => this.#database.query(sql) as unknown as MigrationStatement<T>,
				execute: (sql) => this.#database.exec(sql),
			},
			get schemaVersion() {
				return core.schemaVersion;
			},
			get instanceId() {
				return core.instanceId;
			},
			withTransaction: (operation) => this.transaction(() => operation()),
			assertNotQuarantined: (kind, id) => this.assertNotQuarantined(kind, id),
		});
	}

	private authorityCensusPopulated(): boolean {
		let populated = false;
		for (const table of AUTHORITY_CENSUS_TABLES) {
			const exists = this.#database
				.query<{ name: string }, [string]>("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
				.get(table);
			if (!exists) continue;
			const where = table === "meta" ? " WHERE key <> 'instance_id'" : "";
			if (this.#database.query(`SELECT 1 FROM ${table}${where} LIMIT 1`).get()) populated = true;
		}
		try {
			for (const row of this.#database.query<{ epoch: number }, []>("SELECT epoch FROM sessions").all()) {
				if (!Number.isSafeInteger(row.epoch) || row.epoch < 0 || row.epoch >= Number.MAX_SAFE_INTEGER)
					throw new Error("invalid session epoch");
			}
		} catch (error) {
			if (!(error as Error).message.includes("no such table")) throw error;
		}
		try {
			for (const row of this.#work.laneJobHistoryRows()) {
				const job = parseLaneJobRecord(row.record_json);
				if (job.jobId !== row.job_id) throw new WorkAttemptStateError();
				this.#database.query("SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = ?").get(job.jobId);
			}
			for (const row of this.#work.workAttemptRows()) {
				const runtime = this.#work.workAttemptGet(row.op_ref)!;
				if (runtime.settledAt === null)
					this.#database
						.query("SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = ?")
						.get(runtime.jobId);
			}
			this.#work.laneReportOpenCount();
		} catch (error) {
			if (!(error as Error).message.includes("no such table")) throw error;
		}
		try {
			this.#database
				.query<{ n: number }, []>(
					"SELECT COUNT(*) AS n FROM inbound_messages WHERE (state <> 'done' OR turn_state IN ('bound','accepted')) AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = inbound_messages.message_id)",
				)
				.get();
		} catch (error) {
			if (!(error as Error).message.includes("no such table")) throw error;
		}
		try {
			this.#database
				.query<{ n: number }, []>(
					"SELECT COUNT(*) AS n FROM monitor_events WHERE stage NOT IN ('delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet') AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'monitor' AND q.subject_id = monitor_events.event_id)",
				)
				.get();
		} catch (error) {
			if (!(error as Error).message.includes("no such table")) throw error;
		}
		return populated;
	}

	private assertInitialAuthority(expected: string | BrokerAuthority): void {
		const bindings = new BindingsGroup(this);
		this.transaction((tx) => bindings.assertInitialAuthority(tx, expected, () => this.authorityCensusPopulated()));
	}
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
	return (
		value !== null &&
		(typeof value === "object" || typeof value === "function") &&
		typeof (value as { then?: unknown }).then === "function"
	);
}

// Capability-shaped helper used by typecheck fixtures and future owner commands.
export function runGroupWrite(group: GroupDb, tx: WriteTx, sql: string): ReturnType<RawStatement["run"]> {
	return group.prepare(sql).run(tx);
}
