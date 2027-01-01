import type { GroupDb, StoreCore } from "../core";
import { activeQuarantineSql } from "../quarantine-provenance";
import type { WriteTx } from "../tx";

export interface WorkQueueRow {
	readonly id: string;
	readonly conversation_origin_key: string;
	readonly name: string;
	readonly text: string;
	readonly cwd: string | null;
	readonly repo: string | null;
	readonly base_ref: string | null;
	readonly model: string | null;
	readonly notify_origin_key: string | null;
	readonly state: "queued" | "started" | "removed";
	readonly created_at: string;
	readonly lane_attempt_name: string | null;
	readonly last_error: string | null;
}

const runnable = `state = 'queued' AND NOT EXISTS (
	SELECT 1 FROM broker_quarantine q WHERE ${activeQuarantineSql("work", "'queue:' || work_queue.id")}
)`;

export class WorkQueueGroup {
	readonly #db: GroupDb;

	constructor(core: StoreCore) {
		this.#db = core.groupDb("work-queue");
	}

	add(
		tx: WriteTx,
		entry: {
			id: string;
			originKey: string;
			name: string;
			text: string;
			cwd?: string;
			repo?: string;
			base?: string;
			model?: string;
			notify?: string;
			state: WorkQueueRow["state"];
			createdAt: string;
		},
	): void {
		this.#db
			.prepare(
				"INSERT INTO work_queue (id, conversation_origin_key, name, text, cwd, repo, base_ref, model, notify_origin_key, state, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
			)
			.run(
				tx,
				entry.id,
				entry.originKey,
				entry.name,
				entry.text,
				entry.cwd ?? null,
				entry.repo ?? null,
				entry.base ?? null,
				entry.model ?? null,
				entry.notify ?? null,
				entry.state,
				entry.createdAt,
			);
	}

	list(tx: WriteTx, originKey: string): WorkQueueRow[] {
		return this.#db
			.prepare("SELECT * FROM work_queue WHERE conversation_origin_key = ? ORDER BY created_at, rowid")
			.allWithWrite(tx, originKey) as WorkQueueRow[];
	}

	getQueued(originKey: string): WorkQueueRow[] {
		return this.#db
			.prepare(`SELECT * FROM work_queue WHERE conversation_origin_key = ? AND ${runnable} ORDER BY created_at, rowid`)
			.all(originKey) as WorkQueueRow[];
	}

	openCount(): number {
		return (this.#db.prepare(`SELECT COUNT(*) AS n FROM work_queue WHERE ${runnable}`).get() as { n: number }).n;
	}

	listQueuedOrigins(): string[] {
		return (
			this.#db
				.prepare(
					`SELECT conversation_origin_key FROM work_queue WHERE ${runnable} GROUP BY conversation_origin_key ORDER BY MIN(created_at), conversation_origin_key`,
				)
				.all() as Array<{ conversation_origin_key: string }>
		).map((row) => row.conversation_origin_key);
	}

	updateState(tx: WriteTx, id: string, state: "started" | "removed", laneAttempt?: string, error?: string): void {
		this.#db
			.prepare(
				"UPDATE work_queue SET state = ?, lane_attempt_name = ?, last_error = ? WHERE id = ? AND state = 'queued'",
			)
			.run(tx, state, laneAttempt ?? null, error ?? null, id);
	}

	setError(tx: WriteTx, id: string, error: string): void {
		this.#db.prepare("UPDATE work_queue SET last_error = ? WHERE id = ? AND state = 'queued'").run(tx, error, id);
	}

	// Runnable names compete globally. Quarantine only reserves the local
	// unique index slot until the operator explicitly removes the entry.
	nameConflict(tx: WriteTx, originKey: string, name: string): "queued" | "quarantined" | undefined {
		const row = this.#db
			.prepare(
				`SELECT CASE WHEN ${runnable} THEN 'queued' ELSE 'quarantined' END AS conflict
				FROM work_queue WHERE state = 'queued' AND name = ? AND (conversation_origin_key = ? OR (${runnable}))
				ORDER BY conversation_origin_key = ? DESC LIMIT 1`,
			)
			.getWithWrite(tx, name, originKey, originKey) as { conflict: "queued" | "quarantined" } | null;
		return row?.conflict;
	}

	getByName(tx: WriteTx, originKey: string, name: string): WorkQueueRow | undefined {
		return (
			(this.#db
				.prepare(`SELECT * FROM work_queue WHERE conversation_origin_key = ? AND name = ? AND ${runnable}`)
				.getWithWrite(tx, originKey, name) as WorkQueueRow | null) ?? undefined
		);
	}

	removeByName(tx: WriteTx, originKey: string, name: string): boolean {
		return (
			this.#db
				.prepare(
					"UPDATE work_queue SET state = 'removed' WHERE conversation_origin_key = ? AND name = ? AND state = 'queued'",
				)
				.run(tx, originKey, name).changes === 1
		);
	}

	setLimit(tx: WriteTx, originKey: string, limit: number): void {
		if (!Number.isSafeInteger(limit) || limit < 1)
			throw new TypeError("work queue limit must be a positive safe integer");
		this.#db
			.prepare(
				'INSERT INTO work_queue_limit (conversation_origin_key, "limit") VALUES (?, ?) ON CONFLICT(conversation_origin_key) DO UPDATE SET "limit" = excluded."limit"',
			)
			.run(tx, originKey, limit);
	}

	getLimit(tx: WriteTx, originKey: string): number | null {
		return (
			(
				this.#db
					.prepare('SELECT "limit" FROM work_queue_limit WHERE conversation_origin_key = ?')
					.getWithWrite(tx, originKey) as { limit: number } | null
			)?.limit ?? null
		);
	}
}
