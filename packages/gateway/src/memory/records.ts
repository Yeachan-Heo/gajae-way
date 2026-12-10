import { createCipheriv, createDecipheriv, randomBytes, randomUUID } from "node:crypto";
import { chmod, mkdir, open, readdir, readFile, realpath, rename, unlink } from "node:fs/promises";
import { dirname, isAbsolute, join, relative, resolve } from "node:path";
import type { OriginRef } from "@gajae-gateway/protocol";
import { redactSecrets } from "../orchestrator/rebind";
import { memoryTerms } from "./retrieve";

/**
 * Provenance-scoped memory records.
 *
 * Every record has exactly one owner and a source stamped at write time. Who
 * may read it is never stored: it is derived by `viewBasis`/`canView`, the ONLY
 * read-side judgement. Writes carry no access judgement at all.
 *
 * The judgement is made against the AUDIENCE, not the asker: everyone who will
 * be able to read the answer where it is posted. The audience is never an
 * argument an agent supplies: the gateway derives it from the verified trigger
 * of the current turn (see ./asker.ts). No verified human fails closed.
 *
 * Records are encrypted at rest (AES-256-GCM, one data key per record, data
 * keys sealed under a master key that must live outside the agent-reachable
 * workspace/memory roots). A shell reading the record directory sees only
 * ciphertext. Retraction deletes the record's data key and ciphertext
 * (crypto-shredding). The master key is still readable by any process of the
 * same OS user; mem-acl-1210/DESIGN.md records that residual bypass and the
 * recommended uid split.
 */

export const SOURCE_KINDS = ["public_channel", "private_channel", "dm", "local"] as const;
export type SourceKind = (typeof SOURCE_KINDS)[number];

export interface RecordSource {
	readonly kind: SourceKind;
	/** Conversation id (channel/DM) or local session id. */
	readonly id: string;
}

export interface MemoryRecord {
	readonly id: string;
	readonly owner: string;
	readonly created_at: string;
	readonly source: RecordSource;
	/** Who was present when the record was written. Informational only: it never grants access. */
	readonly participants_snapshot: readonly string[];
	readonly body: string;
	readonly refs: readonly string[];
	/** Optional project tag: the unit an approved access request opens. */
	readonly project?: string;
	/** Local tool that produced a `local` record ("codex", "claude-code", ...); used for the source label. */
	readonly tool?: string;
	/** Owner display name captured at write time; used for the source label. */
	readonly owner_name?: string;
}

export type GrantScope =
	| { readonly kind: "record"; readonly record_id: string }
	| { readonly kind: "project"; readonly owner: string; readonly project: string };

export interface Grant {
	readonly id: string;
	readonly scope: GrantScope;
	/** A single principal, or "*" for any verified human asker. */
	readonly asker: string;
	readonly expires_at: string;
	readonly granted_by: string;
	readonly created_at: string;
}

export type AccessRequestStatus = "pending" | "approved" | "denied" | "expired";

export interface AccessRequest {
	readonly id: string;
	readonly scope: GrantScope;
	readonly owner: string;
	readonly asker: string;
	readonly status: AccessRequestStatus;
	readonly created_at: string;
	/** Pending requests lapse to `expired` at this instant. */
	readonly expires_at: string;
	readonly decided_at?: string;
	readonly grant_id?: string;
}

/** Event delivered to the waiting asker once the owner approves. */
export interface AccessGrantedEvent {
	readonly type: "access_granted";
	readonly request_id: string;
	readonly asker: string;
	readonly label: string;
}

/**
 * Owner one-tap approval surface (Slack DM button, etc.). Interface only: the
 * gateway calls `promptOwner` for a new pending request; the sender itself is
 * not implemented in this prototype and nothing is ever posted from tests.
 */
export interface AccessApprovalPort {
	promptOwner(request: AccessRequest, summary: { readonly matches: number; readonly label: string }): Promise<void>;
}

export type ShareMode = "none" | "session" | "project";
export type ViewBasis = "owner" | "public" | "granted";

/**
 * Who will be able to read an answer, resolved by the runtime:
 * - `none`: no verified human triggered the turn (bot, lane report, cron);
 * - `org`: a public channel, or any group whose membership is not known: the
 *   whole organisation is assumed to read it;
 * - `members`: the exact human readers (DM participants, private-channel members
 *   at answer time, or the owner alone for a local CLI/MCP session).
 * `requester` is the verified human who asked, used for access requests and for
 * the deliver-via-DM hint.
 */
export type Audience =
	| { readonly kind: "none" }
	| { readonly kind: "org"; readonly requester?: string }
	| {
			readonly kind: "members";
			readonly members: readonly string[];
			readonly requester?: string;
			/** Set for the owner's own local CLI/MCP session. */
			readonly ownerLocal?: boolean;
	  };

export function audienceRequester(audience: Audience): string | undefined {
	return audience.kind === "none" ? undefined : audience.requester;
}

/** Sends records privately to the requester instead of the shared place. Interface only: no sender ships. */
export interface PrivateDeliveryPort {
	deliverViaDm(requester: string, query: string): Promise<void>;
}

export interface VisibleRecord {
	readonly record: MemoryRecord;
	readonly access: ViewBasis;
	/** Human-readable provenance for the answer, e.g. "민혁님 Codex 세션(승인됨)". */
	readonly label: string;
}

export interface QueryResult {
	/**
	 * `ok`: at least one visible match. `not_shared`: matches exist but none is
	 * shared with the asker (pending, denied and expired requests all look the
	 * same: no reason is ever given). `empty`: nothing matched at all.
	 */
	readonly status: "ok" | "not_shared" | "empty";
	readonly records: readonly VisibleRecord[];
	/** Matching records the audience may not see. Their bodies, ids and owners are never returned. */
	readonly withheld: number;
	/**
	 * Present when some withheld record IS visible to the requester alone: the
	 * answer may be re-asked/delivered in the requester's DM (PrivateDeliveryPort).
	 */
	readonly hint?: "deliver_via_dm";
}

export class RecordStoreError extends Error {
	constructor(
		readonly code:
			| "secret_detected"
			| "empty_summary"
			| "not_owner"
			| "unknown_record"
			| "unknown_grant"
			| "unknown_request"
			| "request_not_pending"
			| "invalid_record"
			| "inside_agent_root"
			| "bad_master_key",
		message: string = code,
	) {
		super(message);
		this.name = "RecordStoreError";
	}
}

/**
 * THE read-side access decision; `canView` is its boolean form.
 *
 * - a record written in a public channel is visible to any audience;
 * - otherwise EVERY reader in the audience must individually be the owner or
 *   hold an unexpired grant from the owner naming this record (or this owner's
 *   project tag) and that reader (or "*");
 * - `none` (no verified human) and `org` (whole organisation) can therefore only
 *   see non-public records through a "*" grant.
 *
 * Being a DM participant or a private-channel member does NOT grant access by
 * itself: sharing is always the owner's explicit act.
 */
export function viewBasis(
	audience: Audience,
	record: MemoryRecord,
	grants: readonly Grant[],
	now: Date,
): ViewBasis | undefined {
	if (audience.kind === "members" && audience.members.length > 0 && audience.members.every((m) => m === record.owner))
		return "owner";
	if (record.source.kind === "public_channel") return "public";
	if (audience.kind === "none") return undefined;
	if (audience.kind === "org")
		return grants.some((grant) => grant.asker === "*" && grantCovers(grant, record, "*", now)) ? "granted" : undefined;
	if (audience.members.length === 0) return undefined;
	return audience.members.every(
		(member) => member === record.owner || grants.some((grant) => grantCovers(grant, record, member, now)),
	)
		? "granted"
		: undefined;
}

export function canView(audience: Audience, record: MemoryRecord, grants: readonly Grant[], now: Date): boolean {
	return viewBasis(audience, record, grants, now) !== undefined;
}

function grantCovers(grant: Grant, record: MemoryRecord, reader: string, now: Date): boolean {
	if (grant.granted_by !== record.owner) return false;
	if (!(now.getTime() < Date.parse(grant.expires_at))) return false;
	if (grant.asker !== "*" && grant.asker !== reader) return false;
	if (grant.scope.kind === "record") return grant.scope.record_id === record.id;
	return grant.scope.owner === record.owner && record.project !== undefined && grant.scope.project === record.project;
}

const TOOL_NAMES: Readonly<Record<string, string>> = { codex: "Codex", "claude-code": "Claude Code" };
const ACCESS_SUFFIX: Readonly<Record<ViewBasis, string>> = { owner: "본인", public: "공개", granted: "승인됨" };

/** Provenance label shown with an answer that used the record. */
export function sourceLabel(record: MemoryRecord, access: ViewBasis): string {
	const who = `${record.owner_name ?? record.owner}님`;
	const place =
		record.source.kind === "local"
			? `${TOOL_NAMES[record.tool ?? ""] ?? record.tool ?? "로컬"} 세션`
			: record.source.kind === "dm"
				? "DM"
				: record.source.kind === "private_channel"
					? "비공개 채널"
					: "공개 채널";
	return `${who} ${place}(${ACCESS_SUFFIX[access]})`;
}

/**
 * Source of a captured chat turn. An OriginRef does not say whether a channel is
 * public, so a channel/thread is `private_channel` unless the caller proved it
 * public: unknown visibility fails closed.
 */
export function sourceFromOrigin(origin: OriginRef, knownPublic = false): RecordSource {
	if (origin.kind === "dm") return { kind: "dm", id: origin.conversationId };
	if (origin.kind === "loopback") return { kind: "local", id: origin.conversationId };
	const id = origin.parentId && origin.kind !== "eventtype" ? origin.parentId : origin.conversationId;
	return { kind: knownPublic ? "public_channel" : "private_channel", id };
}

const MAX_SUMMARY_CHARS = 4000;

/**
 * Local session summaries keep decisions and reasons, never code: fenced and
 * indented code blocks are removed. A secret-shaped value left in the prose
 * rejects the whole summary (fail closed) instead of storing a redacted guess.
 */
export function sanitizeSummary(summary: string): string {
	const withoutFences = summary.replace(/^[ \t]*(```|~~~)[^\n]*\n[\s\S]*?(?:^[ \t]*\1[ \t]*$|(?![\s\S]))/gm, "");
	const lines: string[] = [];
	let previousBlank = true;
	for (const line of withoutFences.split(/\r?\n/)) {
		// An indented code block starts after a blank line; indented list continuations do not.
		if (/^(?: {4}|\t)/.test(line) && (previousBlank || /^(?: {4}|\t)/.test(lines.at(-1) ?? ""))) {
			if (!/^\s*[-*+]|\s*\d+\./.test(line.trim())) continue;
		}
		const blank = line.trim() === "";
		if (blank && previousBlank) continue;
		lines.push(line.replace(/\s+$/, ""));
		previousBlank = blank;
	}
	const cleaned = lines.join("\n").trim();
	if (!cleaned) throw new RecordStoreError("empty_summary", "summary has no prose left after removing code");
	if (redactSecrets(cleaned) !== cleaned)
		throw new RecordStoreError("secret_detected", "summary contains a secret-shaped value; nothing was stored");
	return cleaned.slice(0, MAX_SUMMARY_CHARS);
}

const ID_RE = /^[A-Za-z0-9_-]{1,64}$/;
export const PRINCIPAL_RE = /^[A-Za-z0-9_.:@+-]{1,128}$/;
const DAY_MS = 86_400_000;
const PENDING_REQUEST_TTL_MS = 3 * DAY_MS;
/** A denied request suppresses re-asking the owner for the same scope for this long. */
const DENIAL_QUIET_MS = 30 * DAY_MS;
export const DEFAULT_GRANT_TTL_DAYS = 30;

interface SealedState {
	readonly deks: Record<string, string>;
	readonly grants: readonly Grant[];
	readonly requests: readonly AccessRequest[];
}

function seal(key: Buffer, plaintext: Buffer): Buffer {
	const iv = randomBytes(12);
	const cipher = createCipheriv("aes-256-gcm", key, iv);
	const body = Buffer.concat([cipher.update(plaintext), cipher.final()]);
	return Buffer.concat([iv, cipher.getAuthTag(), body]);
}

function unseal(key: Buffer, sealed: Buffer): Buffer {
	const decipher = createDecipheriv("aes-256-gcm", key, sealed.subarray(0, 12));
	decipher.setAuthTag(sealed.subarray(12, 28));
	return Buffer.concat([decipher.update(sealed.subarray(28)), decipher.final()]);
}

function inside(root: string, path: string): boolean {
	const child = relative(root, path);
	return child === "" || (!child.startsWith("..") && !isAbsolute(child));
}

/** Real location of a path that may not exist yet, resolved through its nearest existing ancestor. */
export async function canonicalPath(path: string): Promise<string> {
	let current = resolve(path);
	const suffix: string[] = [];
	for (;;) {
		try {
			return join(await realpath(current), ...suffix.reverse());
		} catch {
			const parent = dirname(current);
			if (parent === current) return resolve(path);
			suffix.push(current.slice(parent.length + 1));
			current = parent;
		}
	}
}

/** Refuses a security-sensitive path that overlaps any agent-reachable root. */
export async function assertOutsideAgentRoots(
	label: string,
	path: string,
	agentRoots: readonly string[],
): Promise<string> {
	const real = await canonicalPath(path);
	for (const root of await Promise.all(agentRoots.map(canonicalPath)))
		if (inside(root, real) || inside(real, root))
			throw new RecordStoreError("inside_agent_root", `${label} ${real} overlaps agent root ${root}`);
	return real;
}

async function writeAtomic(path: string, data: Buffer): Promise<void> {
	const staging = `${path}.${process.pid}.${randomUUID()}.tmp`;
	const handle = await open(staging, "w", 0o600);
	try {
		await handle.writeFile(data);
		await handle.sync();
	} finally {
		await handle.close();
	}
	await rename(staging, path);
}

function sameScope(left: GrantScope, right: GrantScope): boolean {
	if (left.kind === "record" && right.kind === "record") return left.record_id === right.record_id;
	if (left.kind === "project" && right.kind === "project")
		return left.owner === right.owner && left.project === right.project;
	return false;
}

function requestScope(record: MemoryRecord): GrantScope {
	return record.project
		? { kind: "project", owner: record.owner, project: record.project }
		: { kind: "record", record_id: record.id };
}

export interface RecordStoreOptions {
	/** Directory holding ciphertext. Must lie outside every agent root. */
	readonly dir: string;
	/** Operator-provisioned 32-byte master key file. Must lie outside every agent root. */
	readonly keyFile: string;
	/** Directories the agent session can browse (workspace, memory corpus). */
	readonly agentRoots: readonly string[];
	readonly now?: () => Date;
	/** Delivery of access_granted events to the waiting asker. */
	readonly notify?: (event: AccessGrantedEvent) => void;
	/** Owner one-tap approval prompt for each new pending request. */
	readonly approval?: AccessApprovalPort;
}

export class RecordStore {
	readonly #dir: string;
	readonly #master: Buffer;
	readonly #now: () => Date;
	readonly #notify?: (event: AccessGrantedEvent) => void;
	readonly #approval?: AccessApprovalPort;
	#tail: Promise<unknown> = Promise.resolve();

	private constructor(dir: string, master: Buffer, options: RecordStoreOptions) {
		this.#dir = dir;
		this.#master = master;
		this.#now = options.now ?? (() => new Date());
		this.#notify = options.notify;
		this.#approval = options.approval;
	}

	static async open(options: RecordStoreOptions): Promise<RecordStore> {
		const dir = await assertOutsideAgentRoots("record dir", options.dir, options.agentRoots);
		const keyFile = await assertOutsideAgentRoots("master key", options.keyFile, options.agentRoots);
		// The key is provisioned by the operator (`head -c 32 /dev/urandom > key`),
		// never generated here: a store that minted its own key would silently
		// start a second, unreadable corpus whenever the configured path changed.
		let master: Buffer;
		try {
			master = await readFile(keyFile);
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === "ENOENT")
				throw new RecordStoreError("bad_master_key", `master key ${keyFile} is not provisioned`);
			throw error;
		}
		await mkdir(join(dir, "r"), { recursive: true, mode: 0o700 });
		await chmod(dir, 0o700);
		if (master.length !== 32) throw new RecordStoreError("bad_master_key", "master key must be exactly 32 bytes");
		return new RecordStore(dir, master, options);
	}

	/** Serializes every read-modify-write of the sealed state behind the previous one. */
	#serial<T>(work: () => Promise<T>): Promise<T> {
		const result = this.#tail.then(work);
		this.#tail = result.catch(() => {});
		return result;
	}

	async #state(): Promise<SealedState> {
		let state: SealedState;
		try {
			state = JSON.parse(unseal(this.#master, await readFile(join(this.#dir, "state.bin"))).toString("utf8"));
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === "ENOENT") return { deks: {}, grants: [], requests: [] };
			throw error;
		}
		const now = this.#now().getTime();
		return {
			...state,
			requests: state.requests.map((request) =>
				request.status === "pending" && now >= Date.parse(request.expires_at)
					? { ...request, status: "expired" as const }
					: request,
			),
		};
	}

	async #saveState(state: SealedState): Promise<void> {
		await writeAtomic(join(this.#dir, "state.bin"), seal(this.#master, Buffer.from(JSON.stringify(state), "utf8")));
	}

	async #read(state: SealedState, id: string): Promise<MemoryRecord | undefined> {
		const dek = state.deks[id];
		if (!dek) return undefined;
		try {
			const sealed = await readFile(join(this.#dir, "r", `${id}.bin`));
			return JSON.parse(unseal(Buffer.from(dek, "base64"), sealed).toString("utf8")) as MemoryRecord;
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
			throw error;
		}
	}

	async #all(state: SealedState): Promise<MemoryRecord[]> {
		const names = (await readdir(join(this.#dir, "r"))).filter((name) => name.endsWith(".bin")).sort();
		const records: MemoryRecord[] = [];
		for (const name of names) {
			const record = await this.#read(state, name.slice(0, -4));
			if (record) records.push(record);
		}
		return records;
	}

	#newGrant(by: string, scope: GrantScope, asker: string, expiresAt: string): Grant {
		if (!PRINCIPAL_RE.test(by) || (asker !== "*" && !PRINCIPAL_RE.test(asker)))
			throw new RecordStoreError("invalid_record", "invalid principal");
		if (!Number.isFinite(Date.parse(expiresAt)))
			throw new RecordStoreError("invalid_record", "grant requires an expiry");
		return {
			id: randomUUID(),
			scope,
			asker,
			expires_at: new Date(Date.parse(expiresAt)).toISOString(),
			granted_by: by,
			created_at: this.#now().toISOString(),
		};
	}

	/**
	 * Write path: stamps provenance and persists. No access judgement happens here.
	 * Rewriting the same id replaces the record (idempotent closure recovery).
	 */
	write(
		input: Omit<MemoryRecord, "id" | "created_at"> & { readonly id?: string; readonly created_at?: string },
	): Promise<MemoryRecord> {
		return this.#serial(async () => {
			const record: MemoryRecord = {
				id: input.id ?? randomUUID(),
				owner: input.owner,
				created_at: input.created_at ?? this.#now().toISOString(),
				source: { kind: input.source.kind, id: input.source.id },
				participants_snapshot: [...new Set(input.participants_snapshot)].sort(),
				body: input.body,
				refs: [...input.refs],
				...(input.project ? { project: input.project } : {}),
				...(input.tool ? { tool: input.tool } : {}),
				...(input.owner_name ? { owner_name: input.owner_name } : {}),
			};
			validateRecord(record);
			const state = await this.#state();
			const dek = randomBytes(32);
			await writeAtomic(
				join(this.#dir, "r", `${record.id}.bin`),
				seal(dek, Buffer.from(JSON.stringify(record), "utf8")),
			);
			await this.#saveState({ ...state, deks: { ...state.deks, [record.id]: dek.toString("base64") } });
			return record;
		});
	}

	/**
	 * A local (Codex/Claude Code) session summary, owned by `owner`. Session-end
	 * hooks call this without asking anything: the default share is `none`, so
	 * the record is owner-only until the owner approves an access request.
	 * `session`/`project` exist for an owner who explicitly shares one summary;
	 * there is deliberately no global "share automatically" setting.
	 */
	async ingest(input: {
		readonly owner: string;
		readonly ownerName?: string;
		readonly summary: string;
		readonly sessionId: string;
		readonly tool?: string;
		readonly project?: string;
		readonly refs?: readonly string[];
		readonly share?: ShareMode;
		readonly shareWith?: string;
		readonly ttlDays?: number;
	}): Promise<{ readonly record: MemoryRecord; readonly grant?: Grant }> {
		const share = input.share ?? "none";
		if (share === "project" && !input.project)
			throw new RecordStoreError("invalid_record", "share=project requires a project tag");
		const body = sanitizeSummary(input.summary);
		const record = await this.write({
			owner: input.owner,
			source: { kind: "local", id: input.sessionId },
			participants_snapshot: [input.owner],
			body,
			refs: input.refs ?? [],
			...(input.project ? { project: input.project } : {}),
			...(input.tool ? { tool: input.tool } : {}),
			...(input.ownerName ? { owner_name: input.ownerName } : {}),
		});
		if (share === "none") return { record };
		const grant = await this.grant({
			by: input.owner,
			scope:
				share === "session"
					? { kind: "record", record_id: record.id }
					: { kind: "project", owner: input.owner, project: input.project as string },
			asker: input.shareWith ?? "*",
			expiresAt: new Date(this.#now().getTime() + (input.ttlDays ?? DEFAULT_GRANT_TTL_DAYS) * DAY_MS).toISOString(),
		});
		return { record, grant };
	}

	/** Only a record's owner may grant it; a project grant only ever covers the granter's own records. */
	grant(input: {
		readonly by: string;
		readonly scope: GrantScope;
		readonly asker: string;
		readonly expiresAt: string;
	}): Promise<Grant> {
		return this.#serial(async () => {
			const state = await this.#state();
			if (input.scope.kind === "record") {
				const record = await this.#read(state, input.scope.record_id);
				if (!record) throw new RecordStoreError("unknown_record");
				if (record.owner !== input.by) throw new RecordStoreError("not_owner");
			} else if (input.scope.owner !== input.by || !input.scope.project) throw new RecordStoreError("not_owner");
			const grant = this.#newGrant(input.by, input.scope, input.asker, input.expiresAt);
			await this.#saveState({ ...state, grants: [...state.grants, grant] });
			return grant;
		});
	}

	/** Revocation takes effect on the next query; only the granter may revoke. */
	revoke(by: string, grantId: string): Promise<void> {
		return this.#serial(async () => {
			const state = await this.#state();
			const grant = state.grants.find((candidate) => candidate.id === grantId);
			if (!grant) throw new RecordStoreError("unknown_grant");
			if (grant.granted_by !== by) throw new RecordStoreError("not_owner");
			await this.#saveState({ ...state, grants: state.grants.filter((candidate) => candidate.id !== grantId) });
		});
	}

	/** Grants issued by `owner` (the owner's management view). */
	async grants(owner: string): Promise<readonly Grant[]> {
		return (await this.#state()).grants.filter((grant) => grant.granted_by === owner);
	}

	/** Access requests addressed to `owner`. */
	async requests(owner: string): Promise<readonly AccessRequest[]> {
		return (await this.#state()).requests.filter((request) => request.owner === owner);
	}

	/**
	 * Owner approval: issues an expiring, revocable grant at the request's scope
	 * (the project when the record has one) and notifies the waiting asker.
	 */
	approve(by: string, requestId: string, ttlDays = DEFAULT_GRANT_TTL_DAYS): Promise<Grant> {
		return this.#serial(async () => {
			const state = await this.#state();
			const request = state.requests.find((candidate) => candidate.id === requestId);
			if (!request) throw new RecordStoreError("unknown_request");
			if (request.owner !== by) throw new RecordStoreError("not_owner");
			if (request.status !== "pending") throw new RecordStoreError("request_not_pending");
			const now = this.#now();
			const grant = this.#newGrant(
				by,
				request.scope,
				request.asker,
				new Date(now.getTime() + ttlDays * DAY_MS).toISOString(),
			);
			await this.#saveState({
				...state,
				grants: [...state.grants, grant],
				requests: state.requests.map((candidate) =>
					candidate.id === requestId
						? { ...candidate, status: "approved" as const, decided_at: now.toISOString(), grant_id: grant.id }
						: candidate,
				),
			});
			const sample = (await this.#all(state)).find((record) =>
				request.scope.kind === "record"
					? record.id === request.scope.record_id
					: record.owner === request.owner && record.project === request.scope.project,
			);
			this.#notify?.({
				type: "access_granted",
				request_id: requestId,
				asker: request.asker,
				label: sample ? sourceLabel(sample, "granted") : `${request.owner}님 기록(승인됨)`,
			});
			return grant;
		});
	}

	/** Owner refusal. The asker is never told; their queries keep returning `not_shared`. */
	deny(by: string, requestId: string): Promise<void> {
		return this.#serial(async () => {
			const state = await this.#state();
			const request = state.requests.find((candidate) => candidate.id === requestId);
			if (!request) throw new RecordStoreError("unknown_request");
			if (request.owner !== by) throw new RecordStoreError("not_owner");
			if (request.status !== "pending") throw new RecordStoreError("request_not_pending");
			await this.#saveState({
				...state,
				requests: state.requests.map((candidate) =>
					candidate.id === requestId
						? { ...candidate, status: "denied" as const, decided_at: this.#now().toISOString() }
						: candidate,
				),
			});
		});
	}

	/**
	 * Retraction: removes the record's data key, its ciphertext and every grant
	 * and request scoped to that record.
	 */
	retract(by: string, recordId: string): Promise<void> {
		return this.#serial(async () => {
			const state = await this.#state();
			const record = await this.#read(state, recordId);
			if (!record) throw new RecordStoreError("unknown_record");
			if (record.owner !== by) throw new RecordStoreError("not_owner");
			const { [recordId]: _shredded, ...deks } = state.deks;
			const scoped = (scope: GrantScope) => scope.kind === "record" && scope.record_id === recordId;
			await this.#saveState({
				deks,
				grants: state.grants.filter((grant) => !scoped(grant.scope)),
				requests: state.requests.filter((request) => !scoped(request.scope)),
			});
			await unlink(join(this.#dir, "r", `${recordId}.bin`)).catch((error: NodeJS.ErrnoException) => {
				if (error.code !== "ENOENT") throw error;
			});
		});
	}

	/**
	 * Read path. Every matching record passes through `viewBasis` against the
	 * whole audience; one that fails contributes only to the `withheld` count.
	 * For a verified requester, a withheld record the requester could see alone
	 * yields the `deliver_via_dm` hint, and one the requester cannot see opens (or
	 * reuses) one pending access request per owner scope. An empty query matches
	 * every record.
	 */
	recall(audience: Audience, query: string, limit = 10): Promise<QueryResult> {
		return this.#serial(async () => {
			const state = await this.#state();
			const now = this.#now();
			const requester = audienceRequester(audience);
			const alone: Audience | undefined = requester ? { kind: "members", members: [requester], requester } : undefined;
			const terms = [...new Set(memoryTerms(query))];
			const visible: { entry: VisibleRecord; score: number }[] = [];
			const unshared: MemoryRecord[] = [];
			let withheld = 0;
			let privatelyVisible = false;
			for (const record of await this.#all(state)) {
				const haystack = new Set(memoryTerms([record.body, record.project ?? "", ...record.refs].join(" ")));
				const score = terms.length === 0 ? 1 : terms.filter((term) => haystack.has(term)).length;
				if (score === 0) continue;
				const access = viewBasis(audience, record, state.grants, now);
				if (access) {
					const label = `${sourceLabel(record, access)}${
						audience.kind === "members" && audience.ownerLocal ? " · owner 로컬 세션 전용" : ""
					}`;
					visible.push({ entry: { record, access, label }, score });
					continue;
				}
				withheld++;
				if (alone && canView(alone, record, state.grants, now)) privatelyVisible = true;
				else unshared.push(record);
			}
			if (requester && unshared.length > 0) await this.#openRequests(state, requester, unshared, now);
			const cap = Math.max(0, Math.min(50, Math.floor(limit)));
			return {
				status: visible.length > 0 ? "ok" : withheld > 0 ? "not_shared" : "empty",
				records: visible
					.sort((a, b) => b.score - a.score || b.entry.record.created_at.localeCompare(a.entry.record.created_at))
					.slice(0, cap)
					.map((item) => item.entry),
				withheld,
				...(privatelyVisible ? { hint: "deliver_via_dm" as const } : {}),
			};
		});
	}

	async #openRequests(state: SealedState, asker: string, hidden: readonly MemoryRecord[], now: Date): Promise<void> {
		const created: { request: AccessRequest; matches: number; label: string }[] = [];
		const requests = [...state.requests];
		for (const record of hidden) {
			const scope = requestScope(record);
			const blocking = requests.find(
				(request) =>
					request.asker === asker &&
					sameScope(request.scope, scope) &&
					(request.status === "pending" ||
						(request.status === "denied" &&
							now.getTime() < Date.parse(request.decided_at ?? request.created_at) + DENIAL_QUIET_MS)),
			);
			if (blocking) {
				const pending = created.find((item) => item.request.id === blocking.id);
				if (pending) pending.matches++;
				continue;
			}
			const request: AccessRequest = {
				id: randomUUID(),
				scope,
				owner: record.owner,
				asker,
				status: "pending",
				created_at: now.toISOString(),
				expires_at: new Date(now.getTime() + PENDING_REQUEST_TTL_MS).toISOString(),
			};
			requests.push(request);
			created.push({ request, matches: 1, label: sourceLabel(record, "owner") });
		}
		if (created.length === 0) return;
		await this.#saveState({ ...state, requests });
		for (const item of created)
			await this.#approval?.promptOwner(item.request, { matches: item.matches, label: item.label }).catch(() => {});
	}
}

function validateRecord(record: MemoryRecord): void {
	if (!ID_RE.test(record.id)) throw new RecordStoreError("invalid_record", "invalid record id");
	if (!PRINCIPAL_RE.test(record.owner)) throw new RecordStoreError("invalid_record", "record requires one owner");
	if (!SOURCE_KINDS.includes(record.source.kind)) throw new RecordStoreError("invalid_record", "invalid source kind");
	if (!record.source.id) throw new RecordStoreError("invalid_record", "source requires an id");
	if (!Number.isFinite(Date.parse(record.created_at))) throw new RecordStoreError("invalid_record", "bad created_at");
}

const configured = new Map<string, Promise<RecordStore | undefined>>();

/**
 * The deployment's record store, or undefined when no master key is configured
 * (GAJAEWAY_MEMORY_KEY_FILE). The key may live outside $GAJAEWAY_HOME entirely;
 * the store refuses a key or record dir inside workspace/ or memory/.
 */
export function configuredRecordStore(home: string): Promise<RecordStore | undefined> {
	const keyFile = process.env.GAJAEWAY_MEMORY_KEY_FILE;
	if (!keyFile) return Promise.resolve(undefined);
	const dir = process.env.GAJAEWAY_MEMORY_RECORD_DIR ?? join(home, "records");
	const cacheKey = `${home}\0${dir}\0${keyFile}`;
	let store = configured.get(cacheKey);
	if (!store) {
		store = RecordStore.open({ dir, keyFile, agentRoots: [join(home, "workspace"), join(home, "memory")] });
		store.catch(() => configured.delete(cacheKey));
		configured.set(cacheKey, store);
	}
	return store;
}
