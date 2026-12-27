import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { withMainThreadOperation } from "../main-thread-activity";

/** Providers that use rotating OAuth refresh tokens and should not be copied to the broker agent. */
const ROTATING_OAUTH_PROVIDERS = new Set(["anthropic", "gitlab-duo", "openai-codex"]);

// GJC 0.23.1+ creates this trigger in packages/ai/src/auth-storage.ts. SQLite stores the
// definition without IF NOT EXISTS, leading whitespace, or the trailing semicolon, so the
// exact stored SQL is matched byte-for-byte, including every literal and whitespace character.
const CANONICAL_AUTH_TRIGGER_NAME = "retire_oauth_rejected_refresh_attempt_on_complete";
const AUTH_TRIGGER_SQL = `CREATE TRIGGER retire_oauth_rejected_refresh_attempt_on_complete
\t\t\tAFTER UPDATE OF data ON auth_credentials
\t\t\tWHEN NEW.credential_type = 'oauth'
\t\t\t\tAND EXISTS (
\t\t\t\t\tSELECT 1 FROM oauth_refresh_leases l
\t\t\t\t\tJOIN oauth_rejected_refresh_attempts m
\t\t\t\t\t\tON m.credential_id = l.credential_id
\t\t\t\t\t\tAND m.token_fingerprint = l.token_fingerprint
\t\t\t\t\tWHERE l.credential_id = NEW.id
\t\t\t\t)
\t\t\t\tAND CASE
\t\t\t\t\tWHEN json_valid(OLD.data) AND json_valid(NEW.data) THEN (
\t\t\t\t\t\tjson_extract(OLD.data, '$.access') IS NOT json_extract(NEW.data, '$.access')
\t\t\t\t\t\tOR json_extract(OLD.data, '$.refresh') IS NOT json_extract(NEW.data, '$.refresh')
\t\t\t\t\t\tOR json_extract(OLD.data, '$.expires') IS NOT json_extract(NEW.data, '$.expires')
\t\t\t\t\t)
\t\t\t\t\tELSE 0
\t\t\t\tEND
\t\t\tBEGIN
\t\t\t\tDELETE FROM oauth_rejected_refresh_attempts
\t\t\t\tWHERE credential_id = NEW.id
\t\t\t\t\tAND token_fingerprint = (
\t\t\t\t\t\tSELECT token_fingerprint FROM oauth_refresh_leases WHERE credential_id = NEW.id
\t\t\t\t\t);
\t\t\tEND`;
// GJC 0.24 creates the same trigger with its body indented one level deeper. A database keeps
// the text it was created with, so both exact definitions are canonical.
const CANONICAL_AUTH_TRIGGER_SQL: ReadonlySet<unknown> = new Set([
	AUTH_TRIGGER_SQL,
	AUTH_TRIGGER_SQL.replaceAll("\n", "\n\t"),
]);

export class AgentDatabaseError extends Error {
	readonly code = "agent_database_invalid";
	constructor(message: string) {
		super(message);
		this.name = "AgentDatabaseError";
	}
}

// SQLite's read-only WAL reader may rebuild or update the transient -shm index.
// It leaves agent.db and the WAL frames untouched; deleting -shm would invalidate concurrent readers.
export function snapshotAgentDb(source: string, destination: string): void {
	const sourceDb = new Database(source, { readonly: true });
	try {
		const quotedDestination = destination.replaceAll("'", "''");
		withMainThreadOperation("sqlite.vacuum_into", () => sourceDb.exec(`VACUUM INTO '${quotedDestination}'`));
	} finally {
		sourceDb.close();
	}
	assertAgentDb(destination);
}

/**
 * Copy the agent database to the broker agent directory, filtering out OAuth credentials
 * for providers with rotating refresh tokens to avoid sharing tokens between stores.
 * Returns the list of filtered provider names.
 */
export function snapshotAgentDbWithoutRotatingCredentials(source: string, destination: string): string[] {
	const sourceDb = new Database(source, { readonly: true });
	try {
		const quotedDestination = destination.replaceAll("'", "''");
		withMainThreadOperation("sqlite.vacuum_into", () => sourceDb.exec(`VACUUM INTO '${quotedDestination}'`));
	} finally {
		sourceDb.close();
	}

	// Filter out rotating OAuth credentials from the destination database.
	const destDb = new Database(destination);
	let filtered: string[] = [];
	try {
		// Validate copied triggers before any DELETE or merge INSERT can run. SQLite copies
		// persistent triggers with VACUUM INTO; permit only the verified canonical GJC trigger
		// and fail closed for unknown or altered definitions (including the same trigger name).
		assertSupportedAuthCredentialTriggers(destDb);
		const columns = destDb.query("PRAGMA table_info(auth_credentials)").all() as Array<{ name: string }>;
		const hasCredentialType = columns.some((col) => col.name === "credential_type");
		const rotatingRows = selectRotatingOAuthRows(destDb);
		if (rotatingRows.length > 0) {
			const providers = new Set<string>();
			for (const row of rotatingRows) {
				const provider = typeof row.provider === "string" ? row.provider : "";
				if (provider) providers.add(provider);
			}
			if (hasCredentialType) {
				// Only delete OAuth type, keep API-key type
				destDb.exec(`DELETE FROM auth_credentials WHERE ${rotatingOAuthWhere(true)}`);
			} else {
				// Fallback for schemas without credential_type column
				destDb.exec(`DELETE FROM auth_credentials WHERE ${rotatingOAuthWhere(false)}`);
			}
			const remaining = selectRotatingOAuthRows(destDb);
			if (remaining.length > 0) {
				const remainingProviders = [...new Set(remaining.map((row) => String(row.provider ?? "")))].sort().join(", ");
				throw new AgentDatabaseError(
					`rotating OAuth credentials remain after filtering providers=${remainingProviders}`,
				);
			}
			filtered = [...providers];
		}
	} finally {
		destDb.close();
	}

	assertAgentDb(destination);
	return filtered;
}

function assertSupportedAuthCredentialTriggers(database: Database): void {
	const triggers = database
		.query("SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND lower(tbl_name) = 'auth_credentials'")
		.all() as Array<{ name: unknown; sql: unknown }>;
	for (const trigger of triggers) {
		if (trigger.name !== CANONICAL_AUTH_TRIGGER_NAME || !CANONICAL_AUTH_TRIGGER_SQL.has(trigger.sql))
			throw new AgentDatabaseError(
				`agent.db auth_credentials trigger is not the verified canonical definition name=${String(trigger.name ?? "")}`,
			);
	}
}

function rotatingOAuthWhere(hasCredentialType: boolean): string {
	const providers = Array.from(ROTATING_OAUTH_PROVIDERS)
		.map((provider) => `'${provider.replaceAll("'", "''")}'`)
		.join(", ");
	return hasCredentialType ? `provider IN (${providers}) AND credential_type = 'oauth'` : `provider IN (${providers})`;
}

function selectRotatingOAuthRows(database: Database): Array<Record<string, unknown>> {
	const columns = database.query("PRAGMA table_info(auth_credentials)").all() as Array<{ name: string }>;
	const hasCredentialType = columns.some((col) => col.name === "credential_type");
	return database.query(`SELECT * FROM auth_credentials WHERE ${rotatingOAuthWhere(hasCredentialType)}`).all() as Array<
		Record<string, unknown>
	>;
}

function rotatingCredentialKey(row: Record<string, unknown>): string {
	return JSON.stringify(
		Object.keys(row)
			.filter((name) => name !== "id")
			.sort()
			.map((name) => [name, canonicalSqlValue(row[name])]),
	);
}

/**
 * Merge rotating OAuth credentials from an existing broker agent.db into the staged copy.
 * A version 3 manifest is durable provenance that the broker database was provisioned with
 * rotating OAuth rows filtered out, so rows still present there belong to the broker. Without
 * valid version 3 provenance (a version 2 manifest or no manifest at all), a full-copy operator
 * row whose value was later rotated or deleted is indistinguishable from a broker login, so
 * discard every rotating OAuth row and require re-authentication on the broker.
 *
 * Returns the provider names of broker rows that were discarded instead of preserved.
 */
export interface MergeRotatingOAuthCredentialsOptions {
	/** True only when valid version 3 provenance proves broker ownership of existing rows. */
	readonly preserveBrokerOwnedRows?: boolean;
}

export function mergeRotatingOAuthCredentials(
	brokerDbPath: string,
	stagedDbPath: string,
	sourceDbPath: string,
	options: MergeRotatingOAuthCredentialsOptions = {},
): string[] {
	const preserveBrokerOwnedRows = options.preserveBrokerOwnedRows === true;
	const brokerDb = new Database(brokerDbPath, { readonly: true });
	const sourceDb = new Database(sourceDbPath, { readonly: true });
	try {
		const stagedDb = new Database(stagedDbPath);
		try {
			const brokerRows = selectRotatingOAuthRows(brokerDb);
			const brokerProviders = (rows: readonly Record<string, unknown>[]): string[] => [
				...new Set(
					rows
						.map((row) => (typeof row.provider === "string" ? row.provider : ""))
						.filter((provider) => provider.length > 0),
				),
			];
			if (!preserveBrokerOwnedRows) {
				// Ambiguous legacy rows: absence from the current operator source does not prove
				// broker ownership because the copied operator row may have rotated or been deleted.
				if (selectRotatingOAuthRows(stagedDb).length > 0)
					throw new AgentDatabaseError("staged broker agent.db retains filtered rotating OAuth credentials");
				return brokerProviders(brokerRows);
			}
			if (brokerRows.length === 0) return [];

			// A row identical to a current operator rotating OAuth row is a shared legacy copy, not
			// a verifiably broker-specific login. Preserve only rows absent from the operator store.
			const sourceKeys = new Set(selectRotatingOAuthRows(sourceDb).map(rotatingCredentialKey));
			const preservedRows = brokerRows.filter((row) => !sourceKeys.has(rotatingCredentialKey(row)));
			const discardedRows = brokerRows.filter((row) => sourceKeys.has(rotatingCredentialKey(row)));

			// Insert broker credentials into staged database. The rowid comes from the broker store and can
			// collide with an unrelated operator row in the staged copy, so let SQLite assign a fresh one.
			for (const row of preservedRows) {
				const columnNames = Object.keys(row).filter((name) => name !== "id");
				const placeholders = columnNames.map(() => "?").join(", ");
				const values = columnNames.map((name) => row[name]);
				stagedDb
					.query(
						`INSERT INTO auth_credentials (${columnNames.map((n) => `"${n.replaceAll('"', '""')}"`).join(", ")}) VALUES (${placeholders})`,
					)
					.run(...(values as any[]));
			}

			// Verify only verified broker-owned rows remain in the staged copy.
			const expected = rotatingCredentialCounts(preservedRows);
			const actualRows = selectRotatingOAuthRows(stagedDb);
			if (actualRows.some((row) => sourceKeys.has(rotatingCredentialKey(row))))
				throw new AgentDatabaseError("staged broker agent.db contains shared rotating OAuth credentials");
			const actual = rotatingCredentialCounts(actualRows);
			if (actual.size !== expected.size || [...expected].some(([key, count]) => actual.get(key) !== count))
				throw new AgentDatabaseError(
					"staged broker agent.db rotating OAuth credentials do not match broker provenance",
				);
			return brokerProviders(discardedRows);
		} finally {
			stagedDb.close();
		}
	} finally {
		sourceDb.close();
		brokerDb.close();
	}
}

function rotatingCredentialCounts(rows: readonly Record<string, unknown>[]): Map<string, number> {
	const counts = new Map<string, number>();
	for (const row of rows) {
		const key = rotatingCredentialKey(row);
		counts.set(key, (counts.get(key) ?? 0) + 1);
	}
	return counts;
}

/**
 * Verify that a broker database does not retain rotating OAuth credentials copied from the
 * operator source. Broker-owned rows are allowed only when they do not match source rows.
 */
export function assertNoSharedRotatingOAuthCredentials(brokerDbPath: string, sourceDbPath: string): void {
	let brokerDb: Database;
	try {
		brokerDb = new Database(brokerDbPath, { readonly: true });
	} catch (error) {
		throw new AgentDatabaseError(
			`broker agent.db could not be validated: ${error instanceof Error ? error.message : String(error)}`,
		);
	}
	let sourceDb: Database;
	try {
		sourceDb = new Database(sourceDbPath, { readonly: true });
	} catch (error) {
		brokerDb.close();
		throw new AgentDatabaseError(
			`operator agent.db could not be validated: ${error instanceof Error ? error.message : String(error)}`,
		);
	}
	try {
		const brokerRows = selectRotatingOAuthRows(brokerDb);
		if (brokerRows.length === 0) return;
		const sourceKeys = new Set(selectRotatingOAuthRows(sourceDb).map(rotatingCredentialKey));
		if (sourceKeys.size === 0) return;
		const shared = brokerRows.filter((row) => sourceKeys.has(rotatingCredentialKey(row)));
		if (shared.length > 0) {
			const providers = [...new Set(shared.map((row) => String(row.provider ?? "")))].sort().join(", ");
			throw new AgentDatabaseError(
				`broker agent.db retains rotating OAuth credentials from the operator source providers=${providers}`,
			);
		}
	} catch (error) {
		if (error instanceof AgentDatabaseError) throw error;
		throw new AgentDatabaseError(
			`rotating OAuth credentials could not be validated: ${error instanceof Error ? error.message : String(error)}`,
		);
	} finally {
		sourceDb.close();
		brokerDb.close();
	}
}

function validateAgentDbContents(database: Database, suffix = ""): void {
	const integrity = database.query("PRAGMA integrity_check").get() as Record<string, unknown> | null;
	if (!integrity || Object.values(integrity)[0] !== "ok")
		throw new AgentDatabaseError(`agent.db failed integrity_check${suffix}`);
	const credentials = database
		.query("SELECT 1 AS present FROM sqlite_master WHERE type = 'table' AND name = 'auth_credentials'")
		.get() as Record<string, unknown> | null;
	if (!credentials) throw new AgentDatabaseError(`agent.db is missing auth_credentials${suffix}`);
}

export function assertAgentDb(path: string): void {
	const database = new Database(path, { readonly: true });
	try {
		validateAgentDbContents(database);
	} catch (error) {
		if (error instanceof AgentDatabaseError) throw error;
		throw new AgentDatabaseError(
			`agent.db could not be validated: ${error instanceof Error ? error.message : String(error)}`,
		);
	} finally {
		database.close();
	}
}

/**
 * Open a restored database read-write so SQLite can roll back or remove a hot rollback journal
 * left beside it, then validate the recovered database. A read-only opener fails with
 * SQLITE_READONLY_ROLLBACK and leaves the journal in place.
 */
export function recoverAgentDbJournal(path: string): void {
	let database: Database | undefined;
	try {
		database = new Database(path);
		validateAgentDbContents(database, " after journal recovery");
	} catch (error) {
		if (error instanceof AgentDatabaseError) throw error;
		throw new AgentDatabaseError(
			`agent.db journal recovery failed: ${error instanceof Error ? error.message : String(error)}`,
		);
	} finally {
		database?.close();
	}
}

export function readAuthCredentialData(path: string): string[] {
	const database = new Database(path, { readonly: true });
	try {
		const columns = database.query("PRAGMA table_info(auth_credentials)").all() as Array<{ name: string }>;
		const selected = ["data", "token"].filter((name) => columns.some((column) => column.name === name));
		if (selected.length === 0) return [];
		const quoted = selected.map((name) => `"${name.replaceAll('"', '""')}"`).join(", ");
		const rows = database.query(`SELECT ${quoted} FROM auth_credentials`).all() as Array<Record<string, unknown>>;
		return rows.flatMap((row) =>
			selected.flatMap((name) => (typeof row[name] === "string" ? [row[name] as string] : [])),
		);
	} finally {
		database.close();
	}
}

export function credentialFingerprint(path: string): string {
	return credentialFingerprintFiltered(path, false);
}

/**
 * Fingerprint auth_credentials, optionally filtering out rotating OAuth rows.
 * When filtered=true, excludes rows for ROTATING_OAUTH_PROVIDERS with credential_type='oauth'.
 * For legacy schemas without credential_type, every row for those providers is excluded, matching
 * snapshotAgentDbWithoutRotatingCredentials.
 */
export function credentialFingerprintFiltered(path: string, filtered: boolean): string {
	const database = new Database(path, { readonly: true });
	try {
		const columns = database.query("PRAGMA table_info(auth_credentials)").all() as Array<{ name: string }>;
		if (columns.length === 0) throw new AgentDatabaseError("agent.db is missing auth_credentials");
		const columnNames = columns.map((column) => column.name);
		const quotedColumns = columnNames.map((name) => `"${name.replaceAll('"', '""')}"`);

		let query = `SELECT * FROM auth_credentials`;
		if (filtered) {
			const hasCredentialType = columns.some((col) => col.name === "credential_type");
			const providers = Array.from(ROTATING_OAUTH_PROVIDERS)
				.map((provider) => `'${provider.replaceAll("'", "''")}'`)
				.join(", ");
			query += hasCredentialType
				? ` WHERE COALESCE(provider, '') NOT IN (${providers}) OR COALESCE(credential_type, '') <> 'oauth'`
				: ` WHERE COALESCE(provider, '') NOT IN (${providers})`;
		}

		query += ` ORDER BY ${quotedColumns.join(", ")}`;
		const rows = database.query(query).all() as Array<Record<string, unknown>>;
		const canonical = JSON.stringify({
			columns: columnNames,
			rows: rows.map((row) => columnNames.map((name) => canonicalSqlValue(row[name]))),
		});
		return createHash("sha256").update(canonical).digest("hex");
	} catch (error) {
		if (error instanceof AgentDatabaseError) throw error;
		throw new AgentDatabaseError(
			`auth_credentials could not be fingerprinted: ${error instanceof Error ? error.message : String(error)}`,
		);
	} finally {
		database.close();
	}
}

function canonicalSqlValue(value: unknown): unknown {
	if (typeof value === "bigint") return { integer: value.toString() };
	if (value instanceof Uint8Array) return { blob: Buffer.from(value).toString("base64") };
	if (typeof value === "number" && !Number.isFinite(value)) return { number: String(value) };
	return value;
}
