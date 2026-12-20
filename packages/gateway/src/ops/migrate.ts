import { chmod, lstat, mkdir } from "node:fs/promises";
import { join } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import type { GatewayConfig } from "../config";
import { assertNoRestoreJournal, withGatewayLease } from "../offline";
import { Store } from "../store";
import { DatabaseStartupError } from "../store/errors";
import type { BrokerAuthority } from "../store/groups/bindings";
import { LATEST_SCHEMA_VERSION } from "../store/migrations";
import { writeBackup } from "./backup";

function diagnostic(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

async function prepareBackupsDir(home: string): Promise<string> {
	const path = homeLayout(home).backupsDir;
	await mkdir(path, { recursive: true, mode: 0o700 });
	const info = await lstat(path);
	if (!info.isDirectory() || info.isSymbolicLink()) throw new Error(`backup_directory_invalid path=${path}`);
	await chmod(path, 0o700);
	return path;
}

function sameAuthority(left: BrokerAuthority | null, right: BrokerAuthority | null): boolean {
	if (left === null || right === null) return left === right;
	return left.canonicalAgentDir === right.canonicalAgentDir && left.identity === right.identity;
}

/**
 * Offline schema upgrade under the gateway lease. Writes a validated pre-migration
 * backup, applies migrations without initializing or changing recorded broker
 * authority, and leaves the database ready for census/cutover.
 */
export async function runMigrate(config: GatewayConfig): Promise<number> {
	try {
		return await withGatewayLease(config.home, async () => {
			await assertNoRestoreJournal(config.home);
			const layout = homeLayout(config.home);
			const info = await lstat(layout.db);
			if (!info.isFile() || info.isSymbolicLink())
				throw new DatabaseStartupError("schema_mismatch", `database path is not a regular file: ${layout.db}`);
			const before = await Store.openReadonly(layout.db);
			let currentVersion: number;
			let recordedAuthority: BrokerAuthority | null;
			try {
				currentVersion = before.schemaVersion;
				try {
					recordedAuthority = before.bindings.authority;
				} catch (error) {
					if (!(error as Error).message.includes("no such table: broker_authority")) throw error;
					recordedAuthority = null;
				}
			} finally {
				before.close();
			}
			if (currentVersion === LATEST_SCHEMA_VERSION) {
				console.log(
					JSON.stringify({
						event: "migrate_noop",
						schemaVersion: currentVersion,
						authority: recordedAuthority,
					}),
				);
				return 0;
			}
			if (currentVersion > LATEST_SCHEMA_VERSION)
				throw new DatabaseStartupError(
					"newer_schema",
					`database schema ${currentVersion} is newer than supported schema ${LATEST_SCHEMA_VERSION}`,
				);
			const backupsDir = await prepareBackupsDir(config.home);
			const stamp = new Date().toISOString().replace(/[:.]/g, "-");
			const backupPath = join(
				backupsDir,
				`pre-migrate-schema-${currentVersion}-to-${LATEST_SCHEMA_VERSION}-${stamp}.db`,
			);
			const backupSource = await Store.openReadonly(layout.db);
			let backup: { path: string; sha256: string; bytes: number };
			try {
				backup = await writeBackup(backupSource.core, backupPath);
			} finally {
				backupSource.close();
			}
			const database = await Store.open(layout.db);
			try {
				if (!sameAuthority(database.bindings.authority, recordedAuthority))
					throw new Error("migration_authority_changed: schema migration must preserve recorded broker authority");
				console.log(
					JSON.stringify({
						event: "migrate_completed",
						fromSchema: currentVersion,
						schemaVersion: database.schemaVersion,
						authority: database.bindings.authority,
						backup: { path: backup.path, sha256: backup.sha256 },
					}),
				);
				return 0;
			} finally {
				database.close();
			}
		});
	} catch (error) {
		console.error(diagnostic(error));
		return 1;
	}
}
