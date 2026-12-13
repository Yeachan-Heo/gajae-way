import { randomUUID } from "node:crypto";

/** The producer's caller owns the private ledger connection and its lifetime. */
interface ProducerLedger {
	exec(sql: string): void;
	transaction<T>(work: () => T): { immediate(): T };
	query<Row = unknown>(
		sql: string,
	): {
		get(...args: (string | null)[]): Row | null;
		all(): Row[];
		run(...args: (string | number | null)[]): { lastInsertRowid: number | bigint };
	};
}

/** Only a trusted source adapter may assert completeness over ALL task inputs. */
export type ChangeObservation =
	| {
			kind: "complete";
			revision: string;
			proofRef: string;
			coverage: "all-inputs";
			pendingDecision: boolean;
			dueFollowUp: boolean;
			timeDependent: boolean;
			coverageGap: boolean;
	  }
	| { kind: "unknown"; reason: string };
type ObservationRow = {
	sequence: number;
	outcome: string;
	proof_ref: string | null;
	revision: string | null;
	checkpoint: string | null;
	reason: string | null;
};
type OutboxRow = {
	id: string;
	sequence: number;
	revision: string | null;
	proof_ref: string | null;
	state: string;
	receipt: string | null;
};
export type ProducerResult = { outcome: "unchanged" | "pending" | "accepted" | "uncertain"; id?: string };

function complete(value: ChangeObservation): value is Extract<ChangeObservation, { kind: "complete" }> {
	return (
		value?.kind === "complete" &&
		typeof value.revision === "string" &&
		value.revision.length > 0 &&
		typeof value.proofRef === "string" &&
		value.proofRef.length > 0 &&
		value.coverage === "all-inputs" &&
		[value.pendingDecision, value.dueFollowUp, value.timeDependent, value.coverageGap].every(
			(v) => typeof v === "boolean",
		)
	);
}

/**
 * Standalone producer ledger, NOT the gateway database. One instance owns one monitor.
 * Serialize invocations through this instance; never share its database between live producers.
 * The existing webhook acknowledges admission, not processing. Only confirmProcessed advances
 * the processing checkpoint. Uncertain sends require reconciliation, not automatic replay.
 */
export class ChangeDrivenMonitor {
	#chain: Promise<unknown> = Promise.resolve();
	constructor(private readonly db: ProducerLedger) {
		db.exec(`PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;
			CREATE TABLE IF NOT EXISTS producer_observations (
				sequence INTEGER PRIMARY KEY, observed_at TEXT NOT NULL, outcome TEXT NOT NULL,
				proof_ref TEXT, revision TEXT, checkpoint TEXT, reason TEXT);
			CREATE TABLE IF NOT EXISTS producer_outbox (
				id TEXT PRIMARY KEY, sequence INTEGER NOT NULL, revision TEXT, proof_ref TEXT,
				state TEXT NOT NULL, receipt TEXT);
			CREATE TABLE IF NOT EXISTS producer_checkpoint (
				id INTEGER PRIMARY KEY CHECK(id = 1), sequence INTEGER NOT NULL, revision TEXT NOT NULL);`);
		// A process may have died after submission but before persisting the response.
		db.transaction(() => {
			db.exec("UPDATE producer_outbox SET state = 'uncertain' WHERE state = 'sending'");
			db.exec("UPDATE producer_observations SET outcome = 'uncertain' WHERE outcome = 'sending'");
		}).immediate();
	}

	checkpoint(): string | null {
		return (
			this.db.query<{ revision: string }>("SELECT revision FROM producer_checkpoint WHERE id = 1").get()?.revision ??
			null
		);
	}
	observations(): ObservationRow[] {
		return this.db.query<ObservationRow>("SELECT * FROM producer_observations ORDER BY sequence").all();
	}
	outbox(): OutboxRow[] {
		return this.db.query<OutboxRow>("SELECT * FROM producer_outbox ORDER BY sequence").all();
	}

	/** Only verified non-admission releases an uncertain event for fresh evaluation. */
	confirmNotAdmitted(id: string, evidenceReference: string): void {
		if (!evidenceReference.trim()) throw new Error("verified non-admission evidence is required");
		const updated = this.db
			.query(`UPDATE producer_outbox SET state = 'not-admitted', receipt = ?
				WHERE id = ? AND state = 'uncertain' RETURNING id`)
			.get(evidenceReference, id);
		if (!updated) throw new Error("expected an uncertain producer event");
	}

	/** Receipt must prove the authorized action completed, not just HTTP 202 or a turn starting. */
	confirmProcessed(id: string, receipt: string): void {
		if (!receipt.trim()) throw new Error("a verified processing receipt is required");
		this.db
			.transaction(() => {
				const item = this.db.query<OutboxRow>("SELECT * FROM producer_outbox WHERE id = ?").get(id);
				if (!item) throw new Error("unknown producer event");
				if (item.state === "not-admitted") throw new Error("non-admission evidence conflict");
				if (item.state === "processed") {
					if (item.receipt !== receipt) throw new Error("processing receipt conflict");
					return;
				}
				this.db.query("UPDATE producer_outbox SET state = 'processed', receipt = ? WHERE id = ?").run(receipt, id);
				if (item.revision)
					this.db
						.query(`INSERT INTO producer_checkpoint VALUES (1, ?, ?)
				ON CONFLICT(id) DO UPDATE SET sequence = excluded.sequence, revision = excluded.revision
				WHERE excluded.sequence > producer_checkpoint.sequence`)
						.run(item.sequence, item.revision);
			})
			.immediate();
	}

	run(check: () => Promise<ChangeObservation>, send: (payload: unknown) => Promise<void>): Promise<ProducerResult> {
		const result = this.#chain.then(() => this.#run(check, send));
		this.#chain = result.catch(() => {});
		return result;
	}
	async #run(
		check: () => Promise<ChangeObservation>,
		send: (payload: unknown) => Promise<void>,
	): Promise<ProducerResult> {
		let observation: ChangeObservation;
		try {
			observation = await check();
		} catch {
			observation = { kind: "unknown", reason: "source-check-failed" };
		}
		const trusted = complete(observation) ? observation : null;
		const revision = trusted?.revision ?? null;
		const proofRef = trusted?.proofRef ?? null;
		const eligible =
			trusted &&
			trusted.pendingDecision === false &&
			trusted.dueFollowUp === false &&
			trusted.timeDependent === false &&
			trusted.coverageGap === false;
		const reason = trusted
			? null
			: observation?.kind === "unknown" && typeof observation.reason === "string"
				? observation.reason
				: "invalid-proof";
		const decision = this.db
			.transaction(() => {
				const checkpoint = this.checkpoint();
				const unresolved = this.db
					.query<{ pending_id: string | null }>(`SELECT max(CASE WHEN revision = ? THEN id END) AS pending_id
						FROM producer_outbox WHERE state NOT IN ('processed', 'not-admitted') HAVING count(*) > 0`)
					.get(revision);
				const pending = unresolved?.pending_id;
				const outcome =
					eligible && !unresolved && revision === checkpoint ? "unchanged" : pending ? "pending" : "sending";
				const row = this.db
					.query(`INSERT INTO producer_observations
				(observed_at, outcome, proof_ref, revision, checkpoint, reason) VALUES (?, ?, ?, ?, ?, ?)`)
					.run(new Date().toISOString(), outcome, proofRef, revision, checkpoint, reason);
				const sequence = Number(row.lastInsertRowid);
				if (outcome === "unchanged") return { outcome, sequence } as const;
				if (pending) return { outcome: "pending", sequence, id: pending } as const;
				const id = randomUUID();
				this.db
					.query("INSERT INTO producer_outbox VALUES (?, ?, ?, ?, 'sending', NULL)")
					.run(id, sequence, revision, proofRef);
				return { outcome: "sending", sequence, id } as const;
			})
			.immediate();
		if (decision.outcome !== "sending") return decision;
		let outcome: "accepted" | "uncertain" = "accepted";
		try {
			await send({ producerEventId: decision.id, revision, proofRef, reason });
		} catch {
			outcome = "uncertain";
		}
		this.db
			.transaction(() => {
				this.db
					.query("UPDATE producer_outbox SET state = ? WHERE id = ? AND state = 'sending'")
					.run(outcome, decision.id);
				this.db
					.query("UPDATE producer_observations SET outcome = ? WHERE sequence = ?")
					.run(outcome, decision.sequence);
			})
			.immediate();
		return { outcome, id: decision.id };
	}
}

/** No retries: a transport failure can occur after admission. Never log credentials or response bodies. */
export async function submitWebhook(url: string, token: string, payload: unknown): Promise<void> {
	const destination = new URL(url);
	const localHttp =
		destination.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(destination.hostname);
	if (destination.protocol !== "https:" && !localHttp) throw new Error("webhook requires HTTPS outside loopback");
	const response = await fetch(destination, {
		method: "POST",
		headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
		body: JSON.stringify(payload),
		signal: AbortSignal.timeout(30_000),
		redirect: "error",
	});
	if (response.status !== 202) throw new Error("webhook admission not confirmed");
}
