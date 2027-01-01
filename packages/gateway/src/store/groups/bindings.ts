import { realpathSync } from "node:fs";
import { isAbsolute, normalize } from "node:path";
import { type OriginRef, parseOriginKey } from "@gajae-gateway/protocol";
import { parseLaneJobRecord } from "@gajae-gateway/subsession";
import type { GroupDb, StoreCore } from "../core";
import { BrokerAuthorityError } from "../errors";
import { activeQuarantineSql } from "../quarantine-provenance";
import type { WriteTx } from "../tx";

export interface BrokerAuthority {
	readonly canonicalAgentDir: string;
	readonly identity: string;
}

export interface OwnedBrokerBinding {
	readonly sessionId: string;
	readonly originKey: string;
	readonly epoch: number;
	readonly repo: string;
	readonly authority: BrokerAuthority;
}

export type BrokerQuarantineKind = "inbound" | "work" | "monitor";
export type GjcModelSelection = string | { readonly preset: string };

export interface BrokerQuarantineLift {
	readonly liftId: number;
	readonly kind: BrokerQuarantineKind;
	readonly subjectId: string;
	readonly quarantineCutoverId: string;
	readonly cutoverSeq: number;
	readonly reason: string;
	readonly evidence: string;
	readonly key: string;
	readonly actor: string;
	readonly at: string;
	readonly executionEndUnproven?: true;
}

interface BrokerQuarantineLiftDbRow {
	readonly lift_id: number;
	readonly kind: BrokerQuarantineKind;
	readonly subject_id: string;
	readonly quarantine_cutover_id: string;
	readonly cutover_seq: number;
	readonly reason: string;
	readonly evidence: string;
	readonly audit_key: string;
	readonly lifted_by: string;
	readonly lifted_at: string;
	readonly execution_end_unproven: number;
}

function brokerQuarantineLift(row: BrokerQuarantineLiftDbRow): BrokerQuarantineLift {
	return {
		liftId: row.lift_id,
		kind: row.kind,
		subjectId: row.subject_id,
		quarantineCutoverId: row.quarantine_cutover_id,
		cutoverSeq: row.cutover_seq,
		reason: row.reason,
		evidence: row.evidence,
		key: row.audit_key,
		actor: row.lifted_by,
		at: row.lifted_at,
		...(row.execution_end_unproven === 1 ? { executionEndUnproven: true as const } : {}),
	};
}

export interface ConversationModelRecord {
	readonly selection: GjcModelSelection;
	readonly setBy?: string;
	readonly updatedAt: string;
}

export interface SessionRecord {
	readonly sessionId: string;
	readonly epoch: number;
}

export interface SessionRow {
	readonly origin_key: string;
	readonly origin_ref_json: string | null;
	readonly gjc_session_id: string;
	readonly epoch: number;
	readonly turn_count: number;
	readonly created_at: string;
	readonly last_activity_at: string | null;
	readonly last_bootstrapped_epoch: number;
	readonly bootstrap_applied_at: string | null;
	readonly bootstrap_sections_json: string;
	readonly bootstrap_byte_count: number;
	readonly bootstrap_truncated: number;
	readonly bootstrap_diagnostics_json: string;
	readonly agents_md_epoch: number;
	readonly agents_md_digest: string | null;
}

export interface SessionBootstrap {
	readonly epoch: number;
	readonly lastBootstrappedEpoch: number;
	readonly agentsMdEpoch: number;
	readonly agentsMdDigest: string | null;
	readonly appliedAt: string | null;
	readonly includedSections: readonly string[];
	readonly byteCount: number;
	readonly truncated: boolean;
	readonly diagnostics: readonly string[];
}

function brokerAuthorityKey(authority: BrokerAuthority): string {
	if (
		!authority ||
		typeof authority.identity !== "string" ||
		!authority.identity.trim() ||
		authority.identity.includes("\0") ||
		typeof authority.canonicalAgentDir !== "string" ||
		!isAbsolute(authority.canonicalAgentDir) ||
		normalize(authority.canonicalAgentDir) !== authority.canonicalAgentDir ||
		authority.canonicalAgentDir.includes("\0")
	)
		throw new BrokerAuthorityError("invalid_authority");
	return JSON.stringify([authority.canonicalAgentDir, authority.identity]);
}

function sameRepo(recorded: string, requested: string): boolean {
	if (recorded === requested) return true;
	try {
		return realpathSync(recorded) === realpathSync(requested);
	} catch {
		return false;
	}
}

function parseStringList(value: string): readonly string[] {
	try {
		const parsed: unknown = JSON.parse(value);
		return Array.isArray(parsed) && parsed.every((item) => typeof item === "string") ? parsed : ["projection_corrupt"];
	} catch {
		return ["projection_corrupt"];
	}
}

export function parseModelSelection(value: unknown): GjcModelSelection | undefined {
	if (typeof value === "string") return value.trim() === "" ? undefined : value;
	if (typeof value !== "object" || value === null) return undefined;
	const keys = Object.keys(value);
	if (keys.length !== 1 || keys[0] !== "preset") return undefined;
	const preset = (value as { preset?: unknown }).preset;
	if (typeof preset !== "string" || preset.trim() === "") return undefined;
	return { preset };
}

/** Persistence for sessions, broker ownership, authority, cursors and model overrides. */
export class BindingsGroup {
	readonly #db: GroupDb;

	constructor(core: StoreCore) {
		this.#db = core.groupDb("bindings");
	}

	get activeSessionCount(): number {
		return (this.#db.prepare("SELECT COUNT(*) AS count FROM sessions").get() as { count: number } | null)?.count ?? 0;
	}

	getSessionRecord(originKey: string): SessionRecord | undefined {
		const row = this.#db.prepare("SELECT gjc_session_id, epoch FROM sessions WHERE origin_key = ?").get(originKey) as {
			gjc_session_id: string;
			epoch: number;
		} | null;
		return row ? { sessionId: row.gjc_session_id, epoch: row.epoch } : undefined;
	}

	/** Current bound session identities whose launch credential is still valid. */
	sessionPrincipalBindings(): Array<{ readonly originKey: string; readonly epoch: number }> {
		return (
			this.#db
				.prepare("SELECT origin_key, epoch FROM sessions WHERE gjc_session_id <> '' ORDER BY origin_key")
				.all() as Array<{ origin_key: string; epoch: number }>
		).map((row) => ({ originKey: row.origin_key, epoch: row.epoch }));
	}

	/** Every persisted monitor/eventtype session origin owned by one monitor, including removed event types. */
	monitorSessionOrigins(monitorId: string): OriginRef[] {
		const rows = this.#db
			.prepare(
				"SELECT origin_key FROM sessions WHERE origin_key >= 'monitor/eventtype/' AND origin_key < 'monitor/eventtype0'",
			)
			.all() as Array<{ origin_key: string }>;
		const origins: OriginRef[] = [];
		for (const row of rows) {
			try {
				const origin = parseOriginKey(row.origin_key);
				if (origin.platform === "monitor" && origin.parentId === monitorId) origins.push(origin);
			} catch {
				// A non-canonical legacy key cannot belong to any monitor's session map.
			}
		}
		return origins;
	}

	getOriginByKey(originKey: string): Record<string, unknown> | undefined {
		const row = this.#db.prepare("SELECT origin_ref_json FROM sessions WHERE origin_key = ?").get(originKey) as {
			origin_ref_json: string | null;
		} | null;
		if (!row?.origin_ref_json) return undefined;
		try {
			return JSON.parse(row.origin_ref_json) as Record<string, unknown>;
		} catch {
			return undefined;
		}
	}

	getSessionBootstrap(originKey: string): SessionBootstrap | undefined {
		const row = this.#db
			.prepare(
				"SELECT epoch, last_bootstrapped_epoch, agents_md_epoch, agents_md_digest, bootstrap_applied_at, bootstrap_sections_json, bootstrap_byte_count, bootstrap_truncated, bootstrap_diagnostics_json FROM sessions WHERE origin_key = ?",
			)
			.get(originKey) as {
			epoch: number;
			last_bootstrapped_epoch: number;
			agents_md_epoch: number;
			agents_md_digest: string | null;
			bootstrap_applied_at: string | null;
			bootstrap_sections_json: string;
			bootstrap_byte_count: number;
			bootstrap_truncated: number;
			bootstrap_diagnostics_json: string;
		} | null;
		if (!row) return undefined;
		return {
			epoch: row.epoch,
			lastBootstrappedEpoch: row.last_bootstrapped_epoch,
			agentsMdEpoch: row.agents_md_epoch,
			agentsMdDigest: row.agents_md_digest,
			appliedAt: row.bootstrap_applied_at,
			includedSections: parseStringList(row.bootstrap_sections_json),
			byteCount: row.bootstrap_byte_count,
			truncated: row.bootstrap_truncated === 1,
			diagnostics: parseStringList(row.bootstrap_diagnostics_json),
		};
	}

	recordSessionAgentsBaseline(tx: WriteTx, originKey: string, epoch: number, digest: string): boolean {
		return (
			this.#db
				.prepare(
					"UPDATE sessions SET agents_md_epoch = ?, agents_md_digest = ? WHERE origin_key = ? AND epoch = ? AND (agents_md_epoch < ? OR (agents_md_epoch = ? AND agents_md_digest IS NOT ?))",
				)
				.run(tx, epoch, digest, originKey, epoch, epoch, epoch, digest).changes === 1
		);
	}

	markSessionBootstrapped(
		tx: WriteTx,
		originKey: string,
		epoch: number,
		projection: {
			readonly includedSections: readonly string[];
			readonly byteCount: number;
			readonly truncated: boolean;
			readonly diagnostics: readonly string[];
		},
	): boolean {
		return (
			this.#db
				.prepare(
					"UPDATE sessions SET last_bootstrapped_epoch = ?, bootstrap_applied_at = ?, bootstrap_sections_json = ?, bootstrap_byte_count = ?, bootstrap_truncated = ?, bootstrap_diagnostics_json = ? WHERE origin_key = ? AND epoch = ? AND last_bootstrapped_epoch < ?",
				)
				.run(
					tx,
					epoch,
					new Date().toISOString(),
					JSON.stringify(projection.includedSections),
					projection.byteCount,
					projection.truncated ? 1 : 0,
					JSON.stringify(projection.diagnostics),
					originKey,
					epoch,
					epoch,
				).changes === 1
		);
	}

	bind(tx: WriteTx, originKey: string, sessionId: string): void {
		if (this.brokerAuthority()) throw new BrokerAuthorityError("unowned_session");
		this.#db
			.prepare(
				"INSERT INTO sessions (origin_key, gjc_session_id, created_at) VALUES (?, ?, ?) ON CONFLICT(origin_key) DO UPDATE SET gjc_session_id = excluded.gjc_session_id",
			)
			.run(tx, originKey, sessionId, new Date().toISOString());
	}

	bindAtEpoch(tx: WriteTx, originKey: string, sessionId: string, epoch: number): boolean {
		if (this.brokerAuthority()) throw new BrokerAuthorityError("unowned_session");
		if (!Number.isSafeInteger(epoch) || epoch < 0) throw new Error("session epoch must be a non-negative integer");
		return (
			this.#db
				.prepare(
					"INSERT INTO sessions (origin_key, gjc_session_id, epoch, created_at) VALUES (?, ?, ?, ?) ON CONFLICT(origin_key) DO UPDATE SET gjc_session_id = excluded.gjc_session_id WHERE sessions.epoch = excluded.epoch",
				)
				.run(tx, originKey, sessionId, epoch, new Date().toISOString()).changes === 1
		);
	}

	rotateEpoch(tx: WriteTx, originKey: string, originRefJson?: string): number {
		const now = new Date().toISOString();
		if (originRefJson !== undefined) {
			this.#db
				.prepare(
					"INSERT INTO sessions (origin_key, origin_ref_json, gjc_session_id, epoch, created_at, last_activity_at) VALUES (?, ?, '', 1, ?, ?) ON CONFLICT(origin_key) DO UPDATE SET epoch = epoch + 1, gjc_session_id = '', turn_count = 0, origin_ref_json = excluded.origin_ref_json, last_activity_at = excluded.last_activity_at",
				)
				.run(tx, originKey, originRefJson, now, now);
		} else {
			this.#db
				.prepare(
					"INSERT INTO sessions (origin_key, gjc_session_id, epoch, turn_count, created_at, last_activity_at) VALUES (?, '', 1, 0, ?, ?) ON CONFLICT(origin_key) DO UPDATE SET epoch = epoch + 1, gjc_session_id = '', turn_count = 0, last_activity_at = excluded.last_activity_at",
				)
				.run(tx, originKey, now, now);
		}
		const epoch = (
			this.#db.prepare("SELECT epoch FROM sessions WHERE origin_key = ?").get(originKey) as { epoch: number } | null
		)?.epoch;
		if (epoch === undefined) throw new Error(`session row for ${originKey} disappeared during rotation`);
		return epoch;
	}

	retire(tx: WriteTx, sessionId: string, cutoverId: string): void {
		this.#db
			.prepare(
				"INSERT INTO broker_retired_sessions(session_id, cutover_id) VALUES (?, ?) ON CONFLICT(session_id) DO NOTHING",
			)
			.run(tx, sessionId, cutoverId);
	}

	touch(tx: WriteTx, originKey: string, originRefJson: string, at = new Date().toISOString()): void {
		this.#db
			.prepare("UPDATE sessions SET last_activity_at = ?, origin_ref_json = ? WHERE origin_key = ?")
			.run(tx, at, originRefJson, originKey);
	}

	updateSessionEpoch(tx: WriteTx, originKey: string, newEpoch: number): void {
		this.#db.prepare("UPDATE sessions SET epoch = ? WHERE origin_key = ?").run(tx, newEpoch, originKey);
	}

	touchBoundSession(tx: WriteTx, originKey: string, sessionId: string, epoch: number, at: string): boolean {
		return (
			this.#db
				.prepare(
					"UPDATE sessions SET last_activity_at = ? WHERE origin_key = ? AND gjc_session_id = ? AND epoch = ? AND (last_activity_at IS NULL OR last_activity_at < ?)",
				)
				.run(tx, at, originKey, sessionId, epoch, at).changes === 1
		);
	}

	touchWorkSession(
		tx: WriteTx,
		originKey: string,
		sessionId: string,
		epoch: number,
		at: string,
		originRefJson: string,
	): void {
		this.#db
			.prepare(
				"UPDATE sessions SET last_activity_at = CASE WHEN last_activity_at IS NULL OR last_activity_at < ? THEN ? ELSE last_activity_at END, origin_ref_json = ? WHERE origin_key = ? AND gjc_session_id = ? AND epoch = ?",
			)
			.run(tx, at, at, originRefJson, originKey, sessionId, epoch);
	}

	incrementTurnCount(tx: WriteTx, originKey: string, originRefJson?: string): number {
		const now = new Date().toISOString();
		this.#db
			.prepare(
				"INSERT INTO sessions (origin_key, origin_ref_json, gjc_session_id, epoch, turn_count, created_at, last_activity_at) VALUES (?, ?, '', 0, 1, ?, ?) ON CONFLICT(origin_key) DO UPDATE SET turn_count = turn_count + 1",
			)
			.run(tx, originKey, originRefJson ?? null, now, now);
		return (
			(
				this.#db.prepare("SELECT turn_count FROM sessions WHERE origin_key = ?").get(originKey) as {
					turn_count: number;
				} | null
			)?.turn_count ?? 0
		);
	}

	/**
	 * One page of session rows, oldest first, plus the matching total. Paged in
	 * SQL: a home holds a row per conversation and lane, without bound (#814).
	 */
	sessionPage(page: { limit: number; offset: number; originKey?: string }): {
		total: number;
		rows: Array<{
			origin_ref_json: string | null;
			created_at: string;
			last_activity_at: string | null;
			epoch: number;
			last_bootstrapped_epoch: number;
			bootstrap_applied_at: string | null;
			bootstrap_sections_json: string;
			bootstrap_byte_count: number;
			bootstrap_truncated: number;
			bootstrap_diagnostics_json: string;
		}>;
	} {
		const where = page.originKey === undefined ? "" : " WHERE origin_key = ?";
		const filter = page.originKey === undefined ? [] : [page.originKey];
		const total = (
			this.#db.prepare(`SELECT COUNT(*) AS total FROM sessions${where}`).get(...filter) as { total: number }
		).total;
		const rows = this.#db
			.prepare(
				`SELECT origin_ref_json, created_at, last_activity_at, epoch, last_bootstrapped_epoch, bootstrap_applied_at, bootstrap_sections_json, bootstrap_byte_count, bootstrap_truncated, bootstrap_diagnostics_json FROM sessions${where} ORDER BY created_at, origin_key LIMIT ? OFFSET ?`,
			)
			.all(...filter, page.limit, page.offset) as Array<{
			origin_ref_json: string | null;
			created_at: string;
			last_activity_at: string | null;
			epoch: number;
			last_bootstrapped_epoch: number;
			bootstrap_applied_at: string | null;
			bootstrap_sections_json: string;
			bootstrap_byte_count: number;
			bootstrap_truncated: number;
			bootstrap_diagnostics_json: string;
		}>;
		return { total, rows };
	}

	sessionIdentityRows(): Array<{
		origin_key: string;
		origin_ref_json: string | null;
		gjc_session_id: string;
		epoch: number;
		created_at: string;
		last_activity_at: string | null;
		last_bootstrapped_epoch: number;
		bootstrap_applied_at: string | null;
		bootstrap_sections_json: string;
		bootstrap_byte_count: number;
		bootstrap_truncated: number;
		bootstrap_diagnostics_json: string;
	}> {
		return this.#db
			.prepare(
				"SELECT origin_key, origin_ref_json, gjc_session_id, epoch, created_at, last_activity_at, last_bootstrapped_epoch, bootstrap_applied_at, bootstrap_sections_json, bootstrap_byte_count, bootstrap_truncated, bootstrap_diagnostics_json FROM sessions ORDER BY created_at, origin_key",
			)
			.all() as Array<{
			origin_key: string;
			origin_ref_json: string | null;
			gjc_session_id: string;
			epoch: number;
			created_at: string;
			last_activity_at: string | null;
			last_bootstrapped_epoch: number;
			bootstrap_applied_at: string | null;
			bootstrap_sections_json: string;
			bootstrap_byte_count: number;
			bootstrap_truncated: number;
			bootstrap_diagnostics_json: string;
		}>;
	}

	contextSessionCreatedAt(originKey: string): string | undefined {
		return (
			this.#db.prepare("SELECT created_at FROM sessions WHERE origin_key = ?").get(originKey) as {
				created_at: string;
			} | null
		)?.created_at;
	}

	sessionTurnCount(originKey: string): number {
		return (
			(
				this.#db.prepare("SELECT turn_count FROM sessions WHERE origin_key = ?").get(originKey) as {
					turn_count: number;
				} | null
			)?.turn_count ?? 0
		);
	}

	getSession(originKey: string): string | undefined {
		return (
			this.#db.prepare("SELECT gjc_session_id FROM sessions WHERE origin_key = ?").get(originKey) as {
				gjc_session_id: string;
			} | null
		)?.gjc_session_id;
	}

	workLaneRows(): Array<{ origin_key: string; gjc_session_id: string; last_activity_at: string | null }> {
		return this.#db
			.prepare(
				"SELECT origin_key, gjc_session_id, last_activity_at FROM sessions WHERE origin_key >= 'work/task/' AND origin_key < 'work/task0' AND gjc_session_id <> '' ORDER BY last_activity_at",
			)
			.all() as Array<{ origin_key: string; gjc_session_id: string; last_activity_at: string | null }>;
	}

	workLaneRepoBySessionId(sessionId: string): string | undefined {
		const authority = this.brokerAuthority();
		if (!authority) return undefined;
		return (
			this.#db
				.prepare("SELECT repo FROM broker_owned_bindings WHERE authority_key = ? AND session_id = ?")
				.get(brokerAuthorityKey(authority), sessionId) as { repo: string } | null
		)?.repo;
	}

	hasCutovers(): boolean {
		return this.#db.prepare("SELECT 1 FROM broker_cutovers LIMIT 1").get() !== null;
	}

	isBrokerMode(): boolean {
		return this.brokerAuthority() !== null;
	}

	sessionEpochs(): Array<{ epoch: number }> {
		return this.#db.prepare("SELECT epoch FROM sessions").all() as Array<{ epoch: number }>;
	}

	referencedSessionIds(): ReadonlySet<string> {
		const rows = this.#db
			.prepare(`SELECT b.session_id AS id FROM broker_owned_bindings b
				JOIN broker_authority a ON a.authority_key = b.authority_key
				WHERE a.singleton = 1 AND b.session_id IN (
					SELECT gjc_session_id FROM sessions WHERE gjc_session_id <> ''
					UNION SELECT bound_session_id FROM inbound_messages
					WHERE bound_session_id IS NOT NULL AND state = 'pending'
					AND message_id NOT IN (SELECT subject_id FROM broker_quarantine WHERE kind = 'inbound')
					UNION SELECT session_id FROM work_attempt_runtime WHERE settled_at IS NULL
					AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE ${activeQuarantineSql("work", "work_attempt_runtime.job_id")})
				)`)
			.all() as Array<{ id: string }>;
		return new Set(rows.map((row) => row.id));
	}

	get authority(): BrokerAuthority | null {
		return this.brokerAuthority();
	}

	brokerAuthority(): BrokerAuthority | null {
		const row = this.#db.prepare("SELECT authority_key FROM broker_authority WHERE singleton = 1").get() as {
			authority_key: string;
		} | null;
		if (!row) return null;
		let value: unknown;
		try {
			value = JSON.parse(row.authority_key);
		} catch {
			throw new BrokerAuthorityError("invalid_authority");
		}
		if (!Array.isArray(value) || value.length !== 2 || typeof value[0] !== "string" || typeof value[1] !== "string")
			throw new BrokerAuthorityError("invalid_authority");
		const authority = { canonicalAgentDir: value[0], identity: value[1] };
		if (brokerAuthorityKey(authority) !== row.authority_key) throw new BrokerAuthorityError("invalid_authority");
		return authority;
	}

	assertAuthority(authority: BrokerAuthority): void {
		const current = this.brokerAuthority();
		if (current === null) throw new BrokerAuthorityError("cutover_required");
		if (brokerAuthorityKey(current) !== brokerAuthorityKey(authority))
			throw new BrokerAuthorityError("authority_mismatch");
	}

	setAuthority(tx: WriteTx, authority: BrokerAuthority): void {
		const key = brokerAuthorityKey(authority);
		this.#db
			.prepare(
				"INSERT INTO broker_authority(singleton, authority_key) VALUES (1, ?) ON CONFLICT(singleton) DO UPDATE SET authority_key = excluded.authority_key",
			)
			.run(tx, key);
	}

	initializeAuthority(tx: WriteTx, authority: BrokerAuthority, populated: boolean | (() => boolean)): void {
		const current = this.brokerAuthority();
		if (current !== null) {
			if (brokerAuthorityKey(current) !== brokerAuthorityKey(authority))
				throw new BrokerAuthorityError("authority_mismatch");
			return;
		}
		if (typeof populated === "function" ? populated() : populated) throw new BrokerAuthorityError("cutover_required");
		this.setAuthority(tx, authority);
	}

	assertInitialAuthority(tx: WriteTx, target: string | BrokerAuthority, populated: () => boolean): void {
		const expected: BrokerAuthority =
			typeof target === "string" ? { canonicalAgentDir: target, identity: `gjc:${target}` } : target;
		brokerAuthorityKey(expected);
		const current = this.brokerAuthority();
		if (current !== null) {
			if (brokerAuthorityKey(current) !== brokerAuthorityKey(expected))
				throw new BrokerAuthorityError("authority_mismatch");
			return;
		}
		if (populated()) throw new BrokerAuthorityError("cutover_required");
		this.setAuthority(tx, expected);
	}

	originForSessionId(sessionId: string): string | undefined {
		if (!/^[A-Za-z0-9-]{1,128}$/.test(sessionId)) return undefined;
		const origins = new Set<string>();
		const session = this.#db.prepare("SELECT origin_key FROM sessions WHERE gjc_session_id = ?").get(sessionId) as {
			origin_key: string;
		} | null;
		if (session) origins.add(session.origin_key);
		const authority = this.brokerAuthority();
		if (authority) {
			for (const row of this.#db
				.prepare(
					"SELECT origin_key FROM broker_owned_bindings WHERE authority_key = ? AND session_id = ? AND NOT EXISTS (SELECT 1 FROM broker_retired_sessions r WHERE r.session_id = broker_owned_bindings.session_id)",
				)
				.all(brokerAuthorityKey(authority), sessionId) as Array<{ origin_key: string }>)
				origins.add(row.origin_key);
		}
		return origins.size === 1 ? origins.values().next().value : undefined;
	}

	recordOwnedBinding(tx: WriteTx, binding: OwnedBrokerBinding): boolean {
		this.assertAuthority(binding.authority);
		if (
			!binding.sessionId ||
			!binding.originKey ||
			!isAbsolute(binding.repo) ||
			normalize(binding.repo) !== binding.repo ||
			!Number.isSafeInteger(binding.epoch) ||
			binding.epoch < 0
		)
			throw new BrokerAuthorityError("unowned_session");
		if (this.#db.prepare("SELECT 1 FROM broker_retired_sessions WHERE session_id = ?").get(binding.sessionId))
			throw new BrokerAuthorityError("unowned_session");
		const current = this.getSessionRecord(binding.originKey);
		if (current && current.epoch !== binding.epoch) return false;
		const key = brokerAuthorityKey(binding.authority);
		const previous = this.#db
			.prepare("SELECT origin_key, epoch, repo FROM broker_owned_bindings WHERE authority_key = ? AND session_id = ?")
			.get(key, binding.sessionId) as { origin_key: string; epoch: number; repo: string } | null;
		if (
			previous &&
			(previous.origin_key !== binding.originKey ||
				previous.epoch !== binding.epoch ||
				!sameRepo(previous.repo, binding.repo))
		)
			throw new BrokerAuthorityError("unowned_session");
		this.#db
			.prepare(
				"INSERT INTO broker_owned_bindings(authority_key, session_id, origin_key, epoch, repo, created_at) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(authority_key, session_id) DO NOTHING",
			)
			.run(tx, key, binding.sessionId, binding.originKey, binding.epoch, binding.repo, new Date().toISOString());
		this.#db
			.prepare(
				"INSERT INTO sessions(origin_key, gjc_session_id, epoch, created_at) VALUES (?, ?, ?, ?) ON CONFLICT(origin_key) DO UPDATE SET gjc_session_id = excluded.gjc_session_id",
			)
			.run(tx, binding.originKey, binding.sessionId, binding.epoch, new Date().toISOString());
		return true;
	}

	isRetiredSession(sessionId: string): boolean {
		return this.#db.prepare("SELECT 1 FROM broker_retired_sessions WHERE session_id = ?").get(sessionId) !== null;
	}

	assertOwnedSession(sessionId: string, repo: string, authority: BrokerAuthority): OwnedBrokerBinding {
		this.assertAuthority(authority);
		const row = this.#db
			.prepare("SELECT origin_key, epoch, repo FROM broker_owned_bindings WHERE authority_key = ? AND session_id = ?")
			.get(brokerAuthorityKey(authority), sessionId) as { origin_key: string; epoch: number; repo: string } | null;
		if (!row || !sameRepo(row.repo, repo)) throw new BrokerAuthorityError("unowned_session");
		return { sessionId, originKey: row.origin_key, epoch: row.epoch, repo: row.repo, authority };
	}

	ownedBindingCreatedAt(sessionId: string, repo: string, authority: BrokerAuthority): number | undefined {
		this.assertAuthority(authority);
		const row = this.#db
			.prepare("SELECT repo, created_at FROM broker_owned_bindings WHERE authority_key = ? AND session_id = ?")
			.get(brokerAuthorityKey(authority), sessionId) as { repo: string; created_at: string } | null;
		if (!row || !sameRepo(row.repo, repo)) throw new BrokerAuthorityError("unowned_session");
		const createdAt = Date.parse(row.created_at);
		return Number.isFinite(createdAt) ? createdAt : undefined;
	}

	isQuarantined(kind: BrokerQuarantineKind, id: string): boolean {
		return (
			this.#db.prepare(`SELECT 1 FROM broker_quarantine q WHERE ${activeQuarantineSql(kind, "?")}`).get(id) !== null
		);
	}

	quarantineRow(kind: BrokerQuarantineKind, id: string): { readonly cutoverId: string } | undefined {
		const row = this.#db
			.prepare("SELECT cutover_id FROM broker_quarantine WHERE kind = ? AND subject_id = ?")
			.get(kind, id) as { cutover_id: string } | null;
		return row ? { cutoverId: row.cutover_id } : undefined;
	}

	latestCutoverSeq(): number {
		return (
			(
				this.#db.prepare("SELECT COALESCE(MAX(rowid), 0) AS seq FROM broker_cutovers").get() as {
					seq: number;
				} | null
			)?.seq ?? 0
		);
	}

	activeQuarantineLift(kind: BrokerQuarantineKind, id: string): BrokerQuarantineLift | undefined {
		const row = this.#db
			.prepare(
				`SELECT l.lift_id, l.kind, l.subject_id, l.quarantine_cutover_id, l.cutover_seq,
					l.reason, l.evidence, l.audit_key, l.lifted_by, l.lifted_at, l.execution_end_unproven
				FROM broker_quarantine_lifts l
				JOIN broker_quarantine q
					ON q.kind = l.kind AND q.subject_id = l.subject_id AND q.cutover_id = l.quarantine_cutover_id
				WHERE l.kind = ? AND l.subject_id = ?
					AND l.cutover_seq >= (SELECT COALESCE(MAX(c.rowid), 0) FROM broker_cutovers c)
				ORDER BY l.lift_id DESC LIMIT 1`,
			)
			.get(kind, id) as BrokerQuarantineLiftDbRow | null;
		return row ? brokerQuarantineLift(row) : undefined;
	}

	recordQuarantineLift(
		tx: WriteTx,
		input: {
			readonly kind: BrokerQuarantineKind;
			readonly subjectId: string;
			readonly quarantineCutoverId: string;
			readonly cutoverSeq: number;
			readonly reason: string;
			readonly evidence: string;
			readonly key: string;
			readonly actor: string;
			readonly at: string;
			readonly executionEndUnproven?: boolean;
		},
	): BrokerQuarantineLift {
		const unproven = input.executionEndUnproven === true;
		const result = this.#db
			.prepare(
				"INSERT INTO broker_quarantine_lifts(kind, subject_id, quarantine_cutover_id, cutover_seq, reason, evidence, audit_key, lifted_by, lifted_at, execution_end_unproven) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
			)
			.run(
				tx,
				input.kind,
				input.subjectId,
				input.quarantineCutoverId,
				input.cutoverSeq,
				input.reason,
				input.evidence,
				input.key,
				input.actor,
				input.at,
				unproven ? 1 : 0,
			);
		return {
			liftId: Number(result.lastInsertRowid),
			kind: input.kind,
			subjectId: input.subjectId,
			quarantineCutoverId: input.quarantineCutoverId,
			cutoverSeq: input.cutoverSeq,
			reason: input.reason,
			evidence: input.evidence,
			key: input.key,
			actor: input.actor,
			at: input.at,
			...(unproven ? { executionEndUnproven: true as const } : {}),
		};
	}

	quarantineInvalidWork(tx: WriteTx, jobId: string): void {
		this.#db
			.prepare(
				"INSERT INTO broker_quarantine(kind, subject_id, cutover_id) VALUES (?, ?, ?) ON CONFLICT(kind, subject_id) DO NOTHING",
			)
			.run(tx, "work", jobId, "recovery-auto-quarantine");
	}

	quarantineUnprovenLaneReport(tx: WriteTx, messageId: string): void {
		this.#db
			.prepare(
				"INSERT INTO broker_quarantine(kind, subject_id, cutover_id) VALUES (?, ?, ?) ON CONFLICT(kind, subject_id) DO NOTHING",
			)
			.run(tx, "inbound", messageId, "lane-report-source-reconcile");
	}

	hasCutoverTarget(authority: BrokerAuthority): boolean {
		return (
			this.#db
				.prepare("SELECT 1 FROM broker_cutovers WHERE old_authority = ? OR target_authority = ? LIMIT 1")
				.get(brokerAuthorityKey(authority), brokerAuthorityKey(authority)) !== null
		);
	}

	cutoverSnapshot(id: string): string | undefined {
		return (
			this.#db.prepare("SELECT snapshot_json FROM broker_cutovers WHERE id = ?").get(id) as {
				snapshot_json: string;
			} | null
		)?.snapshot_json;
	}

	latestBrokerCutoverAt(): string | null {
		return (
			(
				this.#db.prepare("SELECT MAX(created_at) AS created_at FROM broker_cutovers").get() as {
					created_at: string | null;
				} | null
			)?.created_at ?? null
		);
	}

	cutoverBrokerAuthority(
		tx: WriteTx,
		input: {
			readonly expectedAuthority: BrokerAuthority | null;
			readonly targetAuthority: BrokerAuthority;
			readonly evidence: string;
			readonly disposition?: "quarantine";
			/**
			 * Per-conversation model overrides the target engine cannot consume. They
			 * are cleared in the same transaction as the authority change, so a fresh
			 * authority can never read a previous engine's selector as its own profile
			 * or model id. An override valid for both engines is left untouched.
			 */
			readonly invalidateModelOverrides?: readonly string[];
		},
	): string {
		const target = brokerAuthorityKey(input.targetAuthority);
		const expected = input.expectedAuthority === null ? null : brokerAuthorityKey(input.expectedAuthority);
		const current = this.brokerAuthority();
		if ((current === null ? null : brokerAuthorityKey(current)) !== expected || expected === target)
			throw new BrokerAuthorityError("authority_mismatch");
		if (this.hasCutoverTarget(input.targetAuthority)) throw new BrokerAuthorityError("authority_mismatch");
		if (typeof input.evidence !== "string" || !input.evidence.trim()) throw new Error("cutover evidence is required");
		if (input.disposition !== undefined && input.disposition !== "quarantine")
			throw new Error("invalid cutover disposition");
		// Quarantining the originating inbound or lane would prevent subsequent answer correlation.
		if (this.#db.prepare("SELECT 1 FROM requester_answers WHERE state = 'open' LIMIT 1").get())
			throw new Error("resolve open requester answers under the current authority before cutover");

		// Queue identities share the work quarantine but never the lanejob- namespace.
		const pendingQueue = this.#db
			.prepare(
				`SELECT 'queue:' || id AS subject FROM work_queue WHERE state = 'queued' AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE ${activeQuarantineSql("work", "'queue:' || work_queue.id")})`,
			)
			.all() as Array<{ subject: string }>;
		let openWork = pendingQueue.length;
		for (const row of this.#db.prepare("SELECT job_id, record_json FROM lane_jobs").all() as Array<{
			job_id: string;
			record_json: string;
		}>) {
			const job = parseLaneJobRecord(row.record_json);
			if (job.jobId !== row.job_id) throw new Error("invalid lane job identity");
			if (
				!this.isQuarantined("work", job.jobId) &&
				(job.attempts.some((attempt) => attempt.endedAt === undefined) ||
					!["done", "aborted", "disposed"].includes(job.state))
			)
				openWork++;
		}
		openWork +=
			(
				this.#db
					.prepare(
						`SELECT COUNT(*) AS n FROM work_attempt_runtime WHERE settled_at IS NULL AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE ${activeQuarantineSql("work", "work_attempt_runtime.job_id")})`,
					)
					.get() as { n: number } | null
			)?.n ?? 0;
		openWork +=
			(
				this.#db.prepare("SELECT COUNT(*) AS n FROM lane_reports WHERE state IN ('pending','claimed')").get() as {
					n: number;
				} | null
			)?.n ?? 0;
		const openInbound =
			(
				this.#db
					.prepare(
						"SELECT COUNT(*) AS n FROM inbound_messages WHERE (state <> 'done' OR turn_state IN ('bound','accepted')) AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = inbound_messages.message_id)",
					)
					.get() as { n: number } | null
			)?.n ?? 0;
		const openMonitors =
			(
				this.#db
					.prepare(
						"SELECT COUNT(*) AS n FROM monitor_events WHERE stage NOT IN ('delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet') AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'monitor' AND q.subject_id = monitor_events.event_id)",
					)
					.get() as { n: number } | null
			)?.n ?? 0;
		if ((openInbound || openWork || openMonitors) && input.disposition !== "quarantine")
			throw new BrokerAuthorityError("old_work_open");

		// The snapshot holds only the rows this cutover overwrites: `sessions`
		// (epoch/gjc_session_id/turn_count are rewritten below). Every other table
		// is left untouched or only gains quarantine/retirement rows, and the full
		// pre-cutover state is the integrity-checked backup named in `evidence`.
		// Serializing the whole database here exceeded the JS string limit on a
		// multi-GB home and failed the cutover with `Out of memory`.
		const snapshot = { sessions: this.#db.prepare("SELECT * FROM sessions").all() };
		const id = crypto.randomUUID();
		this.#db
			.prepare(
				"INSERT INTO broker_cutovers(id, old_authority, target_authority, evidence, disposition, snapshot_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
			)
			.run(
				tx,
				id,
				expected,
				target,
				input.evidence,
				input.disposition ?? "quiescent",
				JSON.stringify(snapshot),
				new Date().toISOString(),
			);

		const quarantines: ReadonlyArray<readonly [BrokerQuarantineKind, string[]]> = [
			["work", pendingQueue.map((row) => row.subject)],
			[
				"inbound",
				(this.#db.prepare("SELECT message_id AS id FROM inbound_messages").all() as Array<{ id: string }>).map(
					(row) => row.id,
				),
			],
			[
				"work",
				(this.#db.prepare("SELECT job_id AS id FROM lane_jobs").all() as Array<{ id: string }>).map((row) => row.id),
			],
			[
				"monitor",
				(this.#db.prepare("SELECT event_id AS id FROM monitor_events").all() as Array<{ id: string }>).map(
					(row) => row.id,
				),
			],
		];
		const quarantine = this.#db.prepare(
			"INSERT INTO broker_quarantine(kind, subject_id, cutover_id) VALUES (?, ?, ?) ON CONFLICT(kind, subject_id) DO NOTHING",
		);
		for (const [kind, ids] of quarantines) for (const subjectId of ids) quarantine.run(tx, kind, subjectId, id);

		const retired = new Set<string>();
		for (const row of this.#db
			.prepare(
				"SELECT gjc_session_id AS id FROM sessions WHERE gjc_session_id <> '' UNION SELECT bound_session_id FROM inbound_messages WHERE bound_session_id IS NOT NULL UNION SELECT session_id FROM work_attempt_runtime UNION SELECT session_id FROM session_tail_cursors UNION SELECT session_id FROM broker_owned_bindings",
			)
			.all() as Array<{ id: string }>)
			retired.add(row.id);
		for (const row of this.#db.prepare("SELECT record_json FROM lane_jobs").all() as Array<{ record_json: string }>)
			for (const sessionId of parseLaneJobRecord(row.record_json).sessions) retired.add(sessionId);
		const retire = this.#db.prepare(
			"INSERT INTO broker_retired_sessions(session_id, cutover_id) VALUES (?, ?) ON CONFLICT(session_id) DO NOTHING",
		);
		for (const sessionId of retired) retire.run(tx, sessionId, id);
		for (const originKey of input.invalidateModelOverrides ?? []) this.modelClear(tx, originKey);
		this.#db.prepare("UPDATE sessions SET epoch = epoch + 1, gjc_session_id = '', turn_count = 0").run(tx);
		this.setAuthority(tx, input.targetAuthority);
		return id;
	}

	modelGet(originKey: string): ConversationModelRecord | undefined {
		const row = this.#db
			.prepare("SELECT selection_json, set_by, updated_at FROM conversation_model WHERE origin_key = ?")
			.get(originKey) as { selection_json: string; set_by: string | null; updated_at: string } | null;
		if (!row) return undefined;
		let selection: unknown;
		try {
			selection = JSON.parse(row.selection_json);
		} catch {
			return undefined;
		}
		const parsed = parseModelSelection(selection);
		if (!parsed) return undefined;
		return { selection: parsed, ...(row.set_by === null ? {} : { setBy: row.set_by }), updatedAt: row.updated_at };
	}

	modelOverrides(): Array<{ readonly originKey: string } & ConversationModelRecord> {
		const rows = this.#db
			.prepare("SELECT origin_key, selection_json, set_by, updated_at FROM conversation_model ORDER BY origin_key")
			.all() as Array<{
			origin_key: string;
			selection_json: string;
			set_by: string | null;
			updated_at: string;
		}>;
		const overrides: Array<{ readonly originKey: string } & ConversationModelRecord> = [];
		for (const row of rows) {
			let selection: unknown;
			try {
				selection = JSON.parse(row.selection_json);
			} catch {
				continue;
			}
			const parsed = parseModelSelection(selection);
			if (!parsed) continue;
			overrides.push({
				originKey: row.origin_key,
				selection: parsed,
				...(row.set_by === null ? {} : { setBy: row.set_by }),
				updatedAt: row.updated_at,
			});
		}
		return overrides;
	}

	modelSet(tx: WriteTx, originKey: string, selection: GjcModelSelection, setBy?: string): void {
		this.#db
			.prepare(
				"INSERT OR REPLACE INTO conversation_model (origin_key, selection_json, set_by, updated_at) VALUES (?, ?, ?, ?)",
			)
			.run(tx, originKey, JSON.stringify(selection), setBy ?? null, new Date().toISOString());
	}

	modelClear(tx: WriteTx, originKey: string): boolean {
		return this.#db.prepare("DELETE FROM conversation_model WHERE origin_key = ?").run(tx, originKey).changes > 0;
	}

	sessionTailCursor(sessionId: string): string | undefined {
		return (
			this.#db.prepare("SELECT cursor FROM session_tail_cursors WHERE session_id = ?").get(sessionId) as {
				cursor: string;
			} | null
		)?.cursor;
	}

	setSessionTailCursor(tx: WriteTx, sessionId: string, cursor: string): void {
		this.#db
			.prepare(
				"INSERT INTO session_tail_cursors(session_id, cursor, updated_at) VALUES (?, ?, ?) ON CONFLICT(session_id) DO UPDATE SET cursor = excluded.cursor, updated_at = excluded.updated_at",
			)
			.run(tx, sessionId, cursor, new Date().toISOString());
	}

	brokerTailCursor(authority: BrokerAuthority, sessionId: string): string | undefined {
		const row = this.#db
			.prepare("SELECT cursor FROM broker_tail_cursors WHERE authority_key = ? AND session_id = ?")
			.get(brokerAuthorityKey(authority), sessionId) as { cursor: string } | null;
		return row?.cursor;
	}

	setBrokerTailCursor(tx: WriteTx, authority: BrokerAuthority, sessionId: string, cursor: string): void {
		this.assertAuthority(authority);
		this.#db
			.prepare(
				"INSERT INTO broker_tail_cursors(authority_key, session_id, cursor, updated_at) VALUES (?, ?, ?, ?) ON CONFLICT(authority_key, session_id) DO UPDATE SET cursor = excluded.cursor, updated_at = excluded.updated_at",
			)
			.run(tx, brokerAuthorityKey(authority), sessionId, cursor, new Date().toISOString());
	}

	/**
	 * Records the intent of one broker mutation before it is issued, or returns the
	 * row a previous attempt left. A `pending` row means an earlier call may or may
	 * not have reached the broker (crash, restart, torn transport): the caller
	 * replays it under the SAME `operationRef`. A `complete` row carries the
	 * original result and the broker is not called again. The exception is an
	 * authenticated busy refusal: the same prompt fingerprint may atomically
	 * re-arm that unused reference before another submission.
	 */
	beginBrokerOperation(
		tx: WriteTx,
		authority: BrokerAuthority,
		input: {
			readonly operation: BrokerOperationKind;
			readonly scope: string;
			readonly operationRef: string;
			readonly requestJson: string;
		},
	): BrokerOperationRecord {
		this.assertAuthority(authority);
		const key = brokerAuthorityKey(authority);
		const existing = this.#db
			.prepare(
				"SELECT operation, scope, operation_ref, request_json, state, result_json FROM broker_operations WHERE authority_key = ? AND operation = ? AND scope = ?",
			)
			.getWithWrite(tx, key, input.operation, input.scope) as BrokerOperationRow | null;
		if (existing) return brokerOperationRecord(existing);
		this.#db
			.prepare(
				"INSERT INTO broker_operations(authority_key, operation, scope, operation_ref, request_json, state, created_at) VALUES (?, ?, ?, ?, ?, 'pending', ?)",
			)
			.run(tx, key, input.operation, input.scope, input.operationRef, input.requestJson, new Date().toISOString());
		return { ...input, state: "pending", resumed: false };
	}

	/** Claim a known-refused prompt immediately before submission, not during preflight. */
	rearmBrokerPromptOperation(
		tx: WriteTx,
		authority: BrokerAuthority,
		intent: BrokerOperationRecord,
	): BrokerOperationRecord {
		this.assertAuthority(authority);
		const existing = this.#db
			.prepare(
				"SELECT operation, scope, operation_ref, request_json, state, result_json FROM broker_operations WHERE authority_key = ? AND operation = 'turn.prompt' AND scope = ?",
			)
			.getWithWrite(tx, brokerAuthorityKey(authority), intent.scope) as BrokerOperationRow | null;
		if (
			!existing ||
			intent.operation !== "turn.prompt" ||
			existing.operation_ref !== intent.operationRef ||
			existing.request_json !== intent.requestJson
		)
			throw new Error("prompt refusal identity changed before submission");
		const record = brokerOperationRecord(existing);
		if (!isBrokerPromptBusyRefusal(record)) return record;
		const changed = this.#db
			.prepare(
				"UPDATE broker_operations SET state = 'pending', result_json = NULL, completed_at = NULL WHERE authority_key = ? AND operation = 'turn.prompt' AND scope = ? AND operation_ref = ? AND request_json = ? AND state = 'complete' AND result_json = ?",
			)
			.run(
				tx,
				brokerAuthorityKey(authority),
				intent.scope,
				intent.operationRef,
				intent.requestJson,
				JSON.stringify(BROKER_PROMPT_BUSY_REFUSAL),
			).changes;
		if (changed !== 1) throw new Error("busy prompt refusal could not be re-armed");
		return {
			operation: "turn.prompt",
			scope: intent.scope,
			operationRef: intent.operationRef,
			requestJson: intent.requestJson,
			state: "pending",
			resumed: false,
		};
	}

	/** Stores the broker's answer for a pending operation; a retry of the same operation then returns it. */
	completeBrokerOperation(
		tx: WriteTx,
		authority: BrokerAuthority,
		operation: BrokerOperationKind,
		scope: string,
		operationRef: string,
		resultJson: string,
	): void {
		this.assertAuthority(authority);
		const changed = this.#db
			.prepare(
				"UPDATE broker_operations SET state = 'complete', result_json = ?, completed_at = ? WHERE authority_key = ? AND operation = ? AND scope = ? AND operation_ref = ? AND state = 'pending'",
			)
			.run(
				tx,
				resultJson,
				new Date().toISOString(),
				brokerAuthorityKey(authority),
				operation,
				scope,
				operationRef,
			).changes;
		if (changed !== 1) {
			// A concurrent same-reference caller can have completed a re-armed
			// prompt while the original caller was waiting out a busy refusal.
			const existing = this.brokerOperation(authority, operation, scope);
			if (
				operation === "turn.prompt" &&
				existing?.operationRef === operationRef &&
				existing.state === "complete" &&
				existing.resultJson === resultJson
			)
				return;
			throw new Error(`broker operation ${operation} ${operationRef} is not pending`);
		}
	}

	/**
	 * Drops an operation row: the broker definitively refused it (nothing applied),
	 * or the caller recorded the outcome in its own durable state in this same
	 * transaction and the intent must not be served to any later attempt.
	 */
	releaseBrokerOperation(
		tx: WriteTx,
		authority: BrokerAuthority,
		operation: BrokerOperationKind,
		scope: string,
		operationRef: string,
	): void {
		this.assertAuthority(authority);
		this.#db
			.prepare(
				"DELETE FROM broker_operations WHERE authority_key = ? AND operation = ? AND scope = ? AND operation_ref = ?",
			)
			.run(tx, brokerAuthorityKey(authority), operation, scope, operationRef);
	}

	/**
	 * Called after a non-work owner durably abandons this prompt in the same
	 * transaction. Absence or age alone never authorizes this release.
	 */
	abandonBrokerPromptBusyRefusal(
		tx: WriteTx,
		owner: { sessionId: string; opRef: string; originKey: string; epoch: number; repo: string },
	): number {
		if (owner.originKey.startsWith("work/task/")) return 0;
		return this.#db
			.prepare(
				`DELETE FROM broker_operations
				WHERE operation = 'turn.prompt' AND scope = ? AND operation_ref = ?
					AND state = 'complete' AND result_json = ?
					AND EXISTS (
						SELECT 1 FROM broker_owned_bindings binding
						JOIN broker_authority authority ON authority.authority_key = binding.authority_key
						WHERE authority.singleton = 1 AND binding.authority_key = broker_operations.authority_key
							AND binding.session_id = ? AND binding.origin_key = ? AND binding.epoch = ? AND binding.repo = ?
					)
					AND NOT EXISTS (SELECT 1 FROM work_attempt_runtime WHERE op_ref = broker_operations.operation_ref)
					AND NOT EXISTS (
						SELECT 1 FROM inbound_messages WHERE turn_op_ref = broker_operations.operation_ref
							AND turn_state IN ('bound', 'accepted')
					)
					AND NOT EXISTS (
						SELECT 1 FROM meta WHERE key GLOB 'monitor_authoring_turn:*' AND
							CASE WHEN json_valid(value) THEN
								json_type(value, '$.opRef') IS NOT 'text'
								OR json_type(value, '$.sessionId') IS NOT 'text'
								OR json_extract(value, '$.opRef') = broker_operations.operation_ref
							ELSE 1 END
					)`,
			)
			.run(
				tx,
				JSON.stringify([owner.sessionId, owner.opRef]),
				owner.opRef,
				JSON.stringify(BROKER_PROMPT_BUSY_REFUSAL),
				owner.sessionId,
				owner.originKey,
				owner.epoch,
				owner.repo,
			).changes;
	}

	/**
	 * Bounds the journal: completed operations older than `completedBefore` and
	 * old pending close intents. Pending creates and prompts are never age-pruned:
	 * a create may have applied before its binding was recorded, and an unknown
	 * prompt status never authorizes resending its non-idempotent clientRef.
	 * Busy refusals retain their fingerprint while retry/recovery is unresolved.
	 * Only a durably settled work attempt with matching current-authority
	 * ownership makes its refusal eligible for the normal completed cutoff.
	 */
	pruneBrokerOperations(
		tx: WriteTx,
		cutoff: { readonly completedBefore: string; readonly pendingBefore: string },
	): number {
		return this.#db
			.prepare(
				`DELETE FROM broker_operations
				WHERE (state = 'complete' AND completed_at < ? AND (
					operation != 'turn.prompt' OR COALESCE(result_json, '') != ? OR EXISTS (
						SELECT 1 FROM work_attempt_runtime runtime
						JOIN lane_jobs job ON job.job_id = runtime.job_id AND job.lane_key = runtime.lane_key
						JOIN broker_owned_bindings owner ON owner.session_id = runtime.session_id
						JOIN broker_authority authority ON authority.authority_key = owner.authority_key
						WHERE authority.singleton = 1
							AND owner.authority_key = broker_operations.authority_key
							AND runtime.op_ref = broker_operations.operation_ref
							AND broker_operations.scope = json_array(runtime.session_id, runtime.op_ref)
							AND runtime.settled_at IS NOT NULL
							AND json_extract(runtime.record_json, '$.settledAt') = runtime.settled_at
							AND owner.origin_key = json_extract(runtime.record_json, '$.sessionKey')
							AND owner.epoch = json_extract(runtime.record_json, '$.epoch')
							AND owner.repo = json_extract(runtime.record_json, '$.cwd')
							AND NOT EXISTS (
								SELECT 1 FROM broker_quarantine q
								WHERE ${activeQuarantineSql("work", "runtime.job_id")}
							)
					)
				)) OR (state = 'pending' AND operation IN ('session.close', 'session.close_if_idle') AND created_at < ?)`,
			)
			.run(tx, cutoff.completedBefore, JSON.stringify(BROKER_PROMPT_BUSY_REFUSAL), cutoff.pendingBefore).changes;
	}

	brokerOperation(
		authority: BrokerAuthority,
		operation: BrokerOperationKind,
		scope: string,
	): BrokerOperationRecord | undefined {
		const row = this.#db
			.prepare(
				"SELECT operation, scope, operation_ref, request_json, state, result_json FROM broker_operations WHERE authority_key = ? AND operation = ? AND scope = ?",
			)
			.get(brokerAuthorityKey(authority), operation, scope) as BrokerOperationRow | null;
		return row ? brokerOperationRecord(row) : undefined;
	}

	/** Any authority's durable intent for this operation/scope, including pre-cutover authority. */
	hasPendingBrokerOperation(operation: BrokerOperationKind, scope: string): boolean {
		return (
			this.#db
				.prepare("SELECT 1 FROM broker_operations WHERE operation = ? AND scope = ? AND state = 'pending' LIMIT 1")
				.get(operation, scope) !== null
		);
	}

	/** Observation only (#688): whether any authority holds a durable `busy` refusal for this prompt op-ref. */
	promptBusyRefused(operationRef: string): boolean {
		return (
			this.#db
				.prepare(
					"SELECT 1 FROM broker_operations WHERE operation = 'turn.prompt' AND operation_ref = ? AND state = 'complete' AND result_json = ? LIMIT 1",
				)
				.get(operationRef, JSON.stringify(BROKER_PROMPT_BUSY_REFUSAL)) !== null
		);
	}

	/**
	 * Check if the active authority has a pending session.create operation for the given scope.
	 * Issue #780, P2 #1: used to distinguish a pending create from a missing
	 * binding so recovery can retain its journal scope until the retired create
	 * is replayed and any unbound session is closed.
	 */
	hasPendingSessionCreate(scope: string): boolean {
		return (
			this.#db
				.prepare(
					"SELECT 1 FROM broker_operations WHERE authority_key = (SELECT authority_key FROM broker_authority WHERE singleton = 1) AND operation = 'session.create' AND scope = ? AND state = 'pending' LIMIT 1",
				)
				.get(scope) !== null
		);
	}

	/** Count up to `limit` unresolved create scopes for durable monitor backpressure. */
	pendingSessionCreateCount(originKey: string, limit: number, tx?: WriteTx): number {
		if (!Number.isSafeInteger(limit) || limit < 0) throw new Error("pending session.create limit must be non-negative");
		const scopePrefix = `${JSON.stringify([originKey]).slice(0, -1)},`;
		const query = this.#db.prepare(
			"SELECT scope FROM broker_operations WHERE authority_key = (SELECT authority_key FROM broker_authority WHERE singleton = 1) AND operation = 'session.create' AND state = 'pending' AND scope >= ? AND scope < ? LIMIT ?",
		);
		return (
			tx
				? query.allWithWrite(tx, scopePrefix, `${scopePrefix}\uffff`, limit)
				: query.all(scopePrefix, `${scopePrefix}\uffff`, limit)
		).length;
	}

	/** Read a bounded set of unresolved retired create scopes for replay after a fresh bind. */
	pendingSessionCreateScopes(
		authority: BrokerAuthority,
		originKey: string,
		beforeEpoch: number,
		limit: number,
	): Array<{ scope: string; epoch: number }> {
		this.assertAuthority(authority);
		if (!Number.isSafeInteger(beforeEpoch) || beforeEpoch < 0)
			throw new Error("pending session.create epoch must be non-negative");
		if (!Number.isSafeInteger(limit) || limit < 0) throw new Error("pending session.create limit must be non-negative");
		const scopePrefix = `${JSON.stringify([originKey]).slice(0, -1)},`;
		const rows = this.#db
			.prepare(
				"SELECT scope FROM broker_operations WHERE authority_key = ? AND operation = 'session.create' AND state = 'pending' AND scope >= ? AND scope < ? ORDER BY scope LIMIT ?",
			)
			.all(brokerAuthorityKey(authority), scopePrefix, `${scopePrefix}\uffff`, limit) as Array<{ scope: string }>;
		const scopes: Array<{ scope: string; epoch: number }> = [];
		for (const { scope } of rows) {
			try {
				const parsed: unknown = JSON.parse(scope);
				if (
					Array.isArray(parsed) &&
					parsed.length === 2 &&
					parsed[0] === originKey &&
					typeof parsed[1] === "number" &&
					Number.isSafeInteger(parsed[1]) &&
					parsed[1] >= 0 &&
					parsed[1] < beforeEpoch
				)
					scopes.push({ scope, epoch: parsed[1] });
			} catch {
				// Malformed journal scopes do not authorize reconciliation.
			}
		}
		return scopes.sort((left, right) => left.epoch - right.epoch).slice(0, limit);
	}

	pendingSessionCreateCreatedAt(authority: BrokerAuthority, scope: string): number | undefined {
		this.assertAuthority(authority);
		const row = this.#db
			.prepare(
				"SELECT created_at FROM broker_operations WHERE authority_key = ? AND operation = 'session.create' AND scope = ? AND state = 'pending'",
			)
			.get(brokerAuthorityKey(authority), scope) as { created_at: string } | null;
		if (!row) return undefined;
		const createdAt = Date.parse(row.created_at);
		return Number.isFinite(createdAt) ? createdAt : undefined;
	}
}

/**
 * `session.close` is the forced close; `session.close_if_idle` is the same broker op
 * sent with `ifIdle: true`. Separate rows keep a replay from turning one kind into
 * the other under a shared idempotency key.
 */
export type BrokerOperationKind = "session.create" | "turn.prompt" | "session.close" | "session.close_if_idle";

/** Normalized authenticated control refusal, never an accepted prompt receipt. */
export const BROKER_PROMPT_BUSY_REFUSAL = { ok: false, error: { code: "busy" } } as const;

export function isBrokerPromptBusyRefusal(record: BrokerOperationRecord | undefined): boolean {
	return (
		record?.operation === "turn.prompt" &&
		record.state === "complete" &&
		record.resultJson === JSON.stringify(BROKER_PROMPT_BUSY_REFUSAL)
	);
}

export interface BrokerOperationRecord {
	readonly operation: BrokerOperationKind;
	readonly scope: string;
	/** The broker-side dedup reference: `--idempotency-key` for global ops, `clientRef` for prompts. */
	readonly operationRef: string;
	readonly requestJson: string;
	readonly state: "pending" | "complete";
	readonly resultJson?: string;
	/** True when an earlier attempt left this row, false when this call recorded the intent. */
	readonly resumed: boolean;
}

interface BrokerOperationRow {
	operation: BrokerOperationKind;
	scope: string;
	operation_ref: string;
	request_json: string;
	state: "pending" | "complete";
	result_json: string | null;
}

function brokerOperationRecord(row: BrokerOperationRow): BrokerOperationRecord {
	return {
		operation: row.operation,
		scope: row.scope,
		operationRef: row.operation_ref,
		requestJson: row.request_json,
		state: row.state,
		...(row.result_json !== null ? { resultJson: row.result_json } : {}),
		resumed: true,
	};
}
