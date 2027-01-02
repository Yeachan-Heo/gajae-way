import { parseLaneJobRecord } from "@gajae-gateway/subsession";
import { deterministicPostMemoryIntentId, isPostDeliveryId } from "../delivery/delivery";
import { withMainThreadOperation } from "../main-thread-activity";
import { reclassifyLegacyWorkReportText } from "../work-output";
import { StoreCore, type StoreOpenOptions } from "./core";
import { AnswersGroup } from "./groups/answers";
import { BindingsGroup, type BrokerAuthority } from "./groups/bindings";
import {
	HISTORY_RETENTION_MS,
	InboxGroup,
	type InboxReconciliationReceipt,
	inboxReconciliationNoticeId,
	RETENTION_BATCH_ROWS,
} from "./groups/inbox";
import { JournalGroup } from "./groups/journal";
import { MemoryGroup, type PostCaptureReconciliation } from "./groups/memory";
import { MonitorsGroup } from "./groups/monitors";
import { OutboxGroup } from "./groups/outbox";
import { WorkAttemptStateError, WorkGroup } from "./groups/work";
import { WorkQueueGroup } from "./groups/work-queue";
import { type OwnedTable, TABLE_OWNER } from "./ownership";
import type { WriteTx } from "./tx";

export { HISTORY_RETENTION_MS };
export const CONFIRMED_DELIVERY_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;
// Non-latest attempt_updated rows are never read by replay (only latest snapshot per key is used).
// Superseded rows can be deleted aggressively without affecting recovery.
export const ATTEMPT_UPDATE_RETENTION_MS = 60 * 60 * 1000; // 1 hour

/** Rendered text carried by a delivery payload, or undefined when unreadable. */
function deliveryPayloadText(row: { readonly payloadJson: string } | undefined): string | undefined {
	if (!row) return undefined;
	try {
		const payload = JSON.parse(row.payloadJson) as { text?: unknown };
		return typeof payload?.text === "string" ? payload.text : undefined;
	} catch {
		return undefined;
	}
}

export interface RetentionSweepResult {
	readonly deleted: Readonly<Record<string, number>>;
	readonly more: boolean;
}

export interface JournalReplayResult {
	readonly attempts: number;
	readonly laneJobs: number;
	readonly deliveries: number;
}

export interface BrokerAuthorityCensus {
	readonly authority: BrokerAuthority | null;
	readonly populated: boolean;
	readonly openInbound: number;
	readonly openWork: number;
	readonly openMonitors: number;
}

/** A cross-post context and capture check against the sanitized payload. */
export interface PostProjectionInput extends Omit<PostCaptureReconciliation, "primaryIntentId"> {
	/** Redacted sanitized text that replaces a stale context body. */
	readonly contextBody: string;
}

/** Owner groups sharing one transaction boundary and one SQLite connection. */
export class Store {
	readonly core: StoreCore;
	readonly bindings: BindingsGroup;
	readonly outbox: OutboxGroup;
	readonly inbox: InboxGroup;
	readonly work: WorkGroup;
	readonly answers: AnswersGroup;
	readonly workQueue: WorkQueueGroup;
	readonly monitors: MonitorsGroup;
	readonly memory: MemoryGroup;
	readonly journal: JournalGroup;

	constructor(core: StoreCore) {
		this.core = core;
		this.bindings = new BindingsGroup(core);
		this.outbox = new OutboxGroup(core, (tx, id) => {
			const link = `held-terminal-delivery:${id}`;
			const key = core.metaGet(link);
			if (!key) return;
			core.metaDelete(link);
			const raw = core.metaGet(key);
			if (!raw) return;
			const receipt = JSON.parse(raw) as InboxReconciliationReceipt;
			if (receipt.outcome === "held" && receipt.evidence.terminalDeliveryIds.includes(id))
				this.trackHeldDeliveries(tx, key, receipt);
		});
		this.inbox = new InboxGroup(core);
		this.answers = new AnswersGroup(core, this.outbox);
		this.work = new WorkGroup(core, (tx, opRef) => this.answers.settleWorkLink(tx, opRef));
		this.workQueue = new WorkQueueGroup(core);
		this.monitors = new MonitorsGroup(core);
		this.memory = new MemoryGroup(core);
		this.journal = new JournalGroup(core);
	}

	/** Persist the sealed plan with its receipt: acknowledgements can outlive the actor and inbox row. */
	trackHeldDeliveries(tx: WriteTx, key: string, receipt: InboxReconciliationReceipt): void {
		const pending: string[] = [];
		for (const id of receipt.evidence.terminalDeliveryIds) {
			const delivery = this.outbox.get(id);
			if (!delivery || delivery.originKey !== receipt.originKey || delivery.state === "expired") return;
			if (delivery.state !== "confirmed") pending.push(id);
		}
		if (pending.length) {
			this.core.metaSet(key, JSON.stringify(receipt));
			for (const id of pending) this.core.metaSet(`held-terminal-delivery:${id}`, key);
			return;
		}
		this.core.metaSet(
			key,
			JSON.stringify({
				...receipt,
				outcome: "delivered",
				reason: "exact_terminal_deliveries_confirmed",
				checkedAt: new Date().toISOString(),
				intervention: null,
			} satisfies InboxReconciliationReceipt),
		);
		this.outbox.expirePending(tx, inboxReconciliationNoticeId(receipt.messageId, receipt.sourceEpoch));
	}

	static async open(path: string, options: StoreOpenOptions = {}): Promise<Store> {
		return new Store(await StoreCore.open(path, options));
	}

	static async openReadonly(path: string): Promise<Store> {
		return new Store(await StoreCore.openReadonly(path));
	}

	static async openAdministrative(path: string): Promise<Store> {
		return new Store(await StoreCore.openAdministrative(path));
	}

	get schemaVersion(): number {
		return this.core.schemaVersion;
	}

	get instanceId(): string {
		return this.core.instanceId;
	}

	transaction<T>(fn: (tx: WriteTx) => T): T {
		return this.core.transaction(fn);
	}

	/**
	 * Reconcile pending work-lane reports against durable source provenance.
	 * Provable legacy links are backfilled, disposed sources are cancelled, and
	 * rows whose source cannot be established are quarantined instead of sent.
	 */
	reconcileLaneReportSources(tx?: WriteTx): {
		readonly linked: number;
		readonly cancelled: number;
		readonly quarantined: number;
	} {
		const reconcile = (writeTx: WriteTx) => {
			const result = { linked: 0, cancelled: 0, quarantined: 0 };
			const candidates = this.inbox
				.pendingUnsubmittedLaneReports()
				.filter((row) => this.work.isWorkLaneReportId(row.messageId));
			if (candidates.length === 0) return result;
			let known: ReadonlyMap<string, string> | undefined;
			const cancelled: string[] = [];
			const revalidated: { readonly messageId: string; readonly body: string }[] = [];
			for (const { messageId: reportId, body, receivedAt } of candidates) {
				let jobId = this.work.laneReportSourceJobId(reportId);
				if (jobId === undefined) {
					known ??= this.work.knownLaneReportSources();
					jobId = known.get(reportId);
					if (jobId !== undefined) {
						this.work.recordLaneReportSource(writeTx, reportId, jobId);
						result.linked++;
					}
				}
				if (jobId === undefined) {
					this.bindings.quarantineUnprovenLaneReport(writeTx, reportId);
					result.quarantined++;
					continue;
				}
				const sourceState = this.work.laneJobSourceState(jobId);
				if (sourceState === "disposed") cancelled.push(reportId);
				else if (sourceState === "missing") {
					this.bindings.quarantineUnprovenLaneReport(writeTx, reportId);
					result.quarantined++;
				} else {
					const runtime = this.work.workAttemptForReportId(reportId, jobId, receivedAt);
					if (runtime === null) {
						// Fail closed when the settled runtime record is corrupt.
						cancelled.push(reportId);
						continue;
					}
					if (runtime === undefined) {
						const next = reclassifyLegacyWorkReportText(body, {
							disposition: "pending",
							excerpt: null,
							proof: null,
						});
						if (next === undefined) cancelled.push(reportId);
						else if (next !== body) revalidated.push({ messageId: reportId, body: next });
						continue;
					}
					const next = reclassifyLegacyWorkReportText(
						body,
						runtime.output,
						runtime.reportId === reportId,
						runtime.terminal?.reasonCode,
					);
					if (next === undefined) cancelled.push(reportId);
					else if (next !== body) revalidated.push({ messageId: reportId, body: next });
				}
			}
			if (cancelled.length > 0) result.cancelled = this.inbox.cancelPendingLaneReports(writeTx, cancelled);
			for (const row of revalidated) this.inbox.updatePendingLaneReportBody(writeTx, row.messageId, row.body);
			return result;
		};
		return tx ? reconcile(tx) : this.transaction(reconcile);
	}

	/**
	 * Pre-send boundary: fence disposed or unproven work-lane sources atomically
	 * with send intent, terminalizing a rejected unsubmitted trigger.
	 */
	markSendAttempted(tx: WriteTx, opRef: string, contextMessageIds: readonly string[] = []): boolean {
		const trigger = this.inbox.turnRow(opRef);
		if (trigger?.source === "lane_report" && this.work.isWorkLaneReportId(trigger.message_id)) {
			let jobId = this.work.laneReportSourceJobId(trigger.message_id);
			if (jobId === undefined) {
				jobId = this.work.knownLaneReportSources().get(trigger.message_id);
				if (jobId === undefined) {
					this.bindings.quarantineUnprovenLaneReport(tx, trigger.message_id);
					return false;
				}
				this.work.recordLaneReportSource(tx, trigger.message_id, jobId);
			}
			const sourceState = this.work.laneJobSourceState(jobId);
			if (sourceState === "disposed") {
				this.inbox.cancelPendingLaneReports(tx, [trigger.message_id]);
				return false;
			}
			if (sourceState === "missing") {
				this.bindings.quarantineUnprovenLaneReport(tx, trigger.message_id);
				return false;
			}
			if (!this.#revalidateLaneReportInbound(tx, trigger.message_id, trigger.body, jobId, trigger.received_at))
				return false;
		}
		return this.inbox.markSendAttempted(tx, opRef, contextMessageIds);
	}

	/**
	 * Atomically suppress a silent replay delivery and detach only a linked open
	 * requester-answer obligation the ledger proves was never handed to an adapter.
	 */
	suppressSilentDelivery(
		tx: WriteTx,
		deliveryId: string,
	): {
		readonly transitioned: boolean;
		readonly projectionsRevoked: boolean;
	} {
		const row = this.outbox.get(deliveryId);
		const neverHandedOff = this.outbox.neverHandedOff(deliveryId);
		const outcome = this.outbox.suppressSilent(tx, deliveryId);
		const transitioned = outcome === "transitioned";
		const terminalExpired = outcome === "already_terminal" && row?.state === "expired";
		if ((transitioned || terminalExpired) && neverHandedOff) this.answers.releaseSilentDelivery(tx, deliveryId);
		// Stop retries for every silent row, but revoke cross-post projections only
		// when durable state proves the post was never handed to an adapter. An
		// inflight or ambiguous legacy post may already be visible in the channel,
		// so its context and memory captures stay as the uncertain record.
		let projectionsRevoked = false;
		if ((transitioned || terminalExpired) && neverHandedOff && row && isPostDeliveryId(deliveryId)) {
			this.inbox.suppressPostContext(tx, row.originKey, deliveryId);
			this.memory.suppressDeliveryCaptures(tx, {
				deliveryId,
				primaryIntentId: deterministicPostMemoryIntentId(deliveryId),
				originKey: row.originKey,
				text: deliveryPayloadText(row),
			});
			projectionsRevoked = true;
		}
		return { transitioned, projectionsRevoked };
	}

	/** Read-only check used to skip write transactions for already-clean projections. */
	postProjectionNeedsRepair(input: PostProjectionInput): boolean {
		if (!isPostDeliveryId(input.deliveryId)) return false;
		const existing = this.inbox.contextRowByMessage(input.originKey, `post/${input.deliveryId}`);
		if (existing !== undefined && input.isStale(existing.body)) return true;
		return this.memory.deliveryCapturesNeedReconciliation({
			...input,
			primaryIntentId: deterministicPostMemoryIntentId(input.deliveryId),
		});
	}

	/**
	 * Remove suppressed prose from a cross-post's context row and daily captures,
	 * including rows whose payload was already rewritten before upgrade. Context
	 * without suppressed prose is kept: adapters may have refined it on confirm.
	 * Returns true when a capture needs memory-corpus revocation.
	 */
	reconcilePostProjection(tx: WriteTx, input: PostProjectionInput): boolean {
		if (!isPostDeliveryId(input.deliveryId)) return false;
		const messageId = `post/${input.deliveryId}`;
		const existing = this.inbox.contextRowByMessage(input.originKey, messageId);
		if (existing !== undefined && input.isStale(existing.body)) {
			if (input.contextBody.length === 0) this.inbox.suppressPostContext(tx, input.originKey, input.deliveryId);
			else this.inbox.updateContextBody(tx, input.originKey, messageId, input.contextBody);
		}
		return this.memory.reconcileDeliveryCaptures(tx, {
			...input,
			primaryIntentId: deterministicPostMemoryIntentId(input.deliveryId),
		});
	}

	/** Revalidate a persisted lane-report trigger body against its raw output before send. */
	#revalidateLaneReportInbound(
		tx: WriteTx,
		messageId: string,
		body: string,
		jobId: string,
		receivedAt: string,
	): boolean {
		const runtime = this.work.workAttemptForReportId(messageId, jobId, receivedAt);
		if (runtime === null) {
			this.inbox.cancelPendingLaneReports(tx, [messageId]);
			return false;
		}
		if (runtime === undefined) {
			const next = reclassifyLegacyWorkReportText(body, {
				disposition: "pending",
				excerpt: null,
				proof: null,
			});
			if (next === undefined) {
				this.inbox.cancelPendingLaneReports(tx, [messageId]);
				return false;
			}
			if (next !== body) {
				if (!this.inbox.updatePendingLaneReportBody(tx, messageId, next)) return false;
				return false;
			}
			return true;
		}
		const next = reclassifyLegacyWorkReportText(
			body,
			runtime.output,
			runtime.reportId === messageId,
			runtime.terminal?.reasonCode,
		);
		if (next === undefined) {
			this.inbox.cancelPendingLaneReports(tx, [messageId]);
			return false;
		}
		if (next !== body) {
			if (!this.inbox.updatePendingLaneReportBody(tx, messageId, next)) return false;
			// The rendered frame carries the old body; reject it so the retry reads
			// the revalidated row rather than sending stale text after the fence.
			return false;
		}
		return true;
	}

	/**
	 * Pre-write boundary for a bound steer: verify the row and source lane are
	 * still eligible, then persist send intent disposal respects. Replays of a
	 * row that already crossed this boundary are not fenced by later disposal.
	 */
	markSteerSendAttempted(
		tx: WriteTx,
		input: { readonly messageId: string; readonly originKey: string; readonly opRef: string },
	): boolean {
		const row = this.inbox.messageRow(input.messageId, input.originKey);
		if (
			row?.state !== "pending" ||
			row.turn_role !== "steer" ||
			row.turn_state !== "bound" ||
			row.turn_op_ref !== input.opRef ||
			this.bindings.isQuarantined("inbound", row.message_id)
		)
			return false;
		const attempted = this.inbox.sendAttemptedForMessage(row.message_id, input.originKey) !== undefined;
		if (!attempted && row.source === "lane_report" && this.work.isWorkLaneReportId(row.message_id)) {
			let jobId = this.work.laneReportSourceJobId(row.message_id);
			if (jobId === undefined) {
				jobId = this.work.knownLaneReportSources().get(row.message_id);
				if (jobId === undefined) {
					this.bindings.quarantineUnprovenLaneReport(tx, row.message_id);
					return false;
				}
				this.work.recordLaneReportSource(tx, row.message_id, jobId);
			}
			const sourceState = this.work.laneJobSourceState(jobId);
			if (sourceState === "disposed") {
				this.inbox.cancelPendingLaneReports(tx, [row.message_id]);
				return false;
			}
			if (sourceState === "missing") {
				this.bindings.quarantineUnprovenLaneReport(tx, row.message_id);
				return false;
			}
			if (!this.#revalidateLaneReportInbound(tx, row.message_id, row.body, jobId, row.received_at)) return false;
		}
		return this.inbox.markSteerSendAttempted(tx, input);
	}

	/**
	 * Rebuild the work-attempt, lane-job and outbox projections from the journal alone. Rows that
	 * already equal their latest journaled snapshot are left untouched; the counts are rows rewritten.
	 */
	replayJournal(): JournalReplayResult {
		return this.transaction((tx) => {
			const work = this.work.replayProjection(tx, this.journal.latest("attempt"), this.journal.latest("lane_job"));
			return { ...work, deliveries: this.outbox.replayProjection(tx, this.journal.latest("delivery")) };
		});
	}

	inspectBrokerAuthority(): BrokerAuthorityCensus {
		let populated = false;
		for (const table of Object.keys(TABLE_OWNER) as OwnedTable[]) {
			if (table !== "schema_migrations" && this.core.tableHasRows(table)) populated = true;
		}
		try {
			for (const row of this.bindings.sessionEpochs()) {
				if (!Number.isSafeInteger(row.epoch) || row.epoch < 0 || row.epoch >= Number.MAX_SAFE_INTEGER)
					throw new Error("invalid session epoch");
			}
		} catch (error) {
			if (!(error as Error).message.includes("no such table")) throw error;
		}
		let openWork = 0;
		try {
			for (const row of this.work.laneJobHistoryRows()) {
				const job = parseLaneJobRecord(row.record_json);
				if (job.jobId !== row.job_id) throw new WorkAttemptStateError();
				if (
					!this.bindings.isQuarantined("work", job.jobId) &&
					(job.attempts.some((attempt) => attempt.endedAt === undefined) ||
						!["done", "aborted", "disposed"].includes(job.state))
				)
					openWork++;
			}
			for (const row of this.work.workAttemptRows()) {
				if (this.bindings.isQuarantined("work", row.job_id)) continue;
				const runtime = this.work.workAttemptGet(row.op_ref);
				if (runtime?.settledAt === null) openWork++;
			}
			openWork += this.work.laneReportOpenCount();
			openWork += this.workQueue.openCount();
		} catch (error) {
			if (!(error as Error).message.includes("no such table")) throw error;
		}
		// Schema 58 added requester_answers; a read-only census of an older database
		// has no such table, but must still count the queued work above.
		try {
			openWork += this.answers.openCount();
		} catch (error) {
			if (!(error as Error).message.includes("no such table")) throw error;
		}
		let openInbound = 0;
		try {
			openInbound = this.inbox.openCount();
		} catch (error) {
			if (!(error as Error).message.includes("no such table")) throw error;
		}
		let openMonitors = 0;
		try {
			openMonitors = this.monitors.openCount();
		} catch (error) {
			if (!(error as Error).message.includes("no such table")) throw error;
		}
		return { authority: this.bindings.authority, populated, openInbound, openWork, openMonitors };
	}

	sweep(now = new Date(), batch = RETENTION_BATCH_ROWS): RetentionSweepResult {
		const cutoffs = {
			historyCutoff: new Date(now.getTime() - HISTORY_RETENTION_MS).toISOString(),
			deliveryCutoff: new Date(now.getTime() - CONFIRMED_DELIVERY_RETENTION_MS).toISOString(),
			now: now.toISOString(),
			batch,
		};
		return withMainThreadOperation("sqlite.retention_sweep", () =>
			this.transaction((tx) => {
				const deleted: Record<string, number> = {};
				this.answers.reconcileConfirmed(tx);
				let more = false;
				const note = (table: string, count: number) => {
					deleted[table] = count;
					if (count >= batch) more = true;
				};
				const inbox = this.inbox.sweep(tx, cutoffs);
				note("inbound_messages", inbox.deleted);
				note("chat_declined_receipts", inbox.receipts);
				if (inbox.more) more = true;
				const watches = this.inbox.sweepWatches(tx, cutoffs);
				note("cross_session_watches", watches.deleted);
				if (watches.more) more = true;
				const monitors = this.monitors.sweep(tx, cutoffs);
				note("monitor_events", monitors.events);
				note("monitor_slots", monitors.slots);
				note("deliveries", this.outbox.sweep(tx, cutoffs));
				note("message_id_aliases", this.inbox.sweepAliases(tx, batch));
				note("lane_reports", this.work.sweep(tx, cutoffs));
				const laneReportSources = this.work.sweepLaneReportSources(tx, batch);
				note("lane_report_sources", laneReportSources.deleted);
				if (laneReportSources.more) more = true;
				let journalDeleted = this.journal.sweep(tx, cutoffs);
				const remainingBudget = batch - journalDeleted;
				if (remainingBudget > 0) {
					journalDeleted += this.journal.sweepAttemptUpdated(tx, {
						updateCutoff: new Date(now.getTime() - ATTEMPT_UPDATE_RETENTION_MS).toISOString(),
						batch: remainingBudget,
					});
				}
				note("work_journal", journalDeleted);
				return { deleted, more };
			}),
		);
	}

	close(): void {
		this.core.close();
	}
}
