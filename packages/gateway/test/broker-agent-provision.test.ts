import { Database } from "bun:sqlite";
import { afterEach, describe, expect, spyOn, test } from "bun:test";
import { createHash } from "node:crypto";
import { lstat, mkdir, mkdtemp, readdir, readFile, realpath, rename, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease, homeLayout } from "@gajae-gateway/home";
import {
	assertAgentDb,
	credentialFingerprint,
	snapshotAgentDbWithoutRotatingCredentials,
} from "../src/broker-agent/agent-db";
import {
	BROKER_AGENT_ALLOWLIST,
	resolveBrokerAgentDataSource,
	resolveBrokerAgentSource,
} from "../src/broker-agent/allowlist";
import { brokerAgentDrift } from "../src/broker-agent/drift";
import { provisionBrokerAgent, recoverProvision } from "../src/broker-agent/provision";

// Exact stored definition from GJC 0.23.3 packages/ai/src/auth-storage.ts after SQLite drops
// IF NOT EXISTS, leading whitespace, and the trailing semicolon.
const CANONICAL_TRIGGER_STORED_SQL_LINES = [
	"CREATE TRIGGER retire_oauth_rejected_refresh_attempt_on_complete",
	"\t\t\tAFTER UPDATE OF data ON auth_credentials",
	"\t\t\tWHEN NEW.credential_type = 'oauth'",
	"\t\t\t\tAND EXISTS (",
	"\t\t\t\t\tSELECT 1 FROM oauth_refresh_leases l",
	"\t\t\t\t\tJOIN oauth_rejected_refresh_attempts m",
	"\t\t\t\t\t\tON m.credential_id = l.credential_id",
	"\t\t\t\t\t\tAND m.token_fingerprint = l.token_fingerprint",
	"\t\t\t\t\tWHERE l.credential_id = NEW.id",
	"\t\t\t\t)",
	"\t\t\t\tAND CASE",
	"\t\t\t\t\tWHEN json_valid(OLD.data) AND json_valid(NEW.data) THEN (",
	"\t\t\t\t\t\tjson_extract(OLD.data, '$.access') IS NOT json_extract(NEW.data, '$.access')",
	"\t\t\t\t\t\tOR json_extract(OLD.data, '$.refresh') IS NOT json_extract(NEW.data, '$.refresh')",
	"\t\t\t\t\t\tOR json_extract(OLD.data, '$.expires') IS NOT json_extract(NEW.data, '$.expires')",
	"\t\t\t\t\t)",
	"\t\t\t\t\tELSE 0",
	"\t\t\t\tEND",
	"\t\t\tBEGIN",
	"\t\t\t\tDELETE FROM oauth_rejected_refresh_attempts",
	"\t\t\t\tWHERE credential_id = NEW.id",
	"\t\t\t\t\tAND token_fingerprint = (",
	"\t\t\t\t\t\tSELECT token_fingerprint FROM oauth_refresh_leases WHERE credential_id = NEW.id",
	"\t\t\t\t\t);",
	"\t\t\tEND",
];
const CANONICAL_TRIGGER_STORED_SQL = CANONICAL_TRIGGER_STORED_SQL_LINES.join("\n");
const UPSTREAM_CANONICAL_TRIGGER_DDL = [
	"\t\t\tCREATE TRIGGER IF NOT EXISTS retire_oauth_rejected_refresh_attempt_on_complete",
	...CANONICAL_TRIGGER_STORED_SQL_LINES.slice(1, -1),
	"\t\t\tEND;",
].join("\n");

interface Fixture {
	readonly root: string;
	readonly home: string;
	readonly source: string;
	readonly agentDir: string;
}

const roots: string[] = [];
const processes: Array<ReturnType<typeof Bun.spawn>> = [];
afterEach(async () => {
	for (const process of processes.splice(0)) {
		if (process.exitCode === null) process.kill("SIGKILL");
		await process.exited;
	}
	for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

async function fixture(): Promise<Fixture> {
	const root = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-agent-provision-")));
	roots.push(root);
	const home = join(root, "home");
	const source = join(root, "operator-agent");
	const agentDir = homeLayout(home).brokerAgentDir;
	await mkdir(home, { recursive: true, mode: 0o700 });
	await mkdir(source, { recursive: true });
	const database = new Database(join(source, "agent.db"));
	database.exec(
		"CREATE TABLE auth_credentials (provider TEXT NOT NULL, token TEXT NOT NULL); CREATE TABLE model_usage (model TEXT NOT NULL, count INTEGER NOT NULL); INSERT INTO auth_credentials VALUES ('provider-a', 'source-token'); INSERT INTO model_usage VALUES ('model-a', 1);",
	);
	database.close();
	await writeFile(join(source, "models.yml"), "model: source-model\n");
	await writeFile(join(source, "config.yml"), "model: source-config\n");
	const presets = join(source, "model-presets");
	await mkdir(presets);
	await writeFile(join(presets, "state.json"), '{"source":true}\n');
	await writeFile(join(presets, "state.backup.json"), '{"backup":true}\n');
	await writeFile(join(presets, "control.json"), '{"control":true}\n');
	return { root, home, source, agentDir };
}

async function provision(f: Fixture, mode: "force" | "update" = "force", source = f.source) {
	const lease = await acquireLease(f.home, "broker");
	try {
		return await provisionBrokerAgent({ home: f.home, agentDir: f.agentDir, source, mode, lease });
	} finally {
		await lease.release();
	}
}

async function provisionFailure(promise: Promise<unknown>): Promise<{ code: unknown; message: string }> {
	let failure: unknown;
	try {
		await promise;
	} catch (error) {
		failure = error;
	}
	if (!failure) throw new Error("expected provision to fail");
	return {
		code: (failure as { code?: unknown }).code,
		message: failure instanceof Error ? failure.message : String(failure),
	};
}

async function putCredential(path: string, token: string): Promise<void> {
	const database = new Database(path);
	database.query("UPDATE auth_credentials SET token = ? WHERE provider = 'provider-a'").run(token);
	database.close();
}

async function seedLegacyProvision(
	f: Fixture,
	options: { brokerLogin?: boolean; oauthProvider?: string; oauthToken?: string } = {},
): Promise<void> {
	const oauthProvider = options.oauthProvider ?? "anthropic";
	const oauthToken = options.oauthToken ?? "operator-anthropic-oauth";
	const sourceDb = new Database(join(f.source, "agent.db"));
	try {
		sourceDb.exec(
			"DROP TABLE auth_credentials; CREATE TABLE auth_credentials (id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL, credential_type TEXT NOT NULL, data TEXT NOT NULL, identity_key TEXT DEFAULT NULL, revision INTEGER NOT NULL DEFAULT 1);",
		);
		const insert = "INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (?, ?, ?, ?)";
		sourceDb.query(insert).run(1, "github", "api_key", "operator-github-key");
		sourceDb.query(insert).run(2, oauthProvider, "oauth", oauthToken);
	} finally {
		sourceDb.close();
	}

	await provision(f, "force");
	const brokerPath = join(f.agentDir, "agent.db");
	const brokerDb = new Database(brokerPath);
	try {
		// Recreate the pre-fix full copy, which included the operator's rotating OAuth row.
		brokerDb
			.query("INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (?, ?, ?, ?)")
			.run(2, oauthProvider, "oauth", oauthToken);
	} finally {
		brokerDb.close();
	}

	const legacyFingerprint = await credentialFingerprint(brokerPath);
	const manifestPath = homeLayout(f.home).brokerProvisionManifest;
	const manifest = JSON.parse(await readFile(manifestPath, "utf8")) as {
		version: number;
		entries: Record<string, { sourceFingerprint?: string; copyFingerprint?: string }>;
	};
	manifest.version = 2;
	const record = manifest.entries["agent.db"];
	if (!record) throw new Error("test fixture is missing agent.db manifest entry");
	record.sourceFingerprint = legacyFingerprint;
	record.copyFingerprint = legacyFingerprint;
	await writeFile(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`, { mode: 0o600 });

	if (options.brokerLogin) {
		const loggedIn = new Database(brokerPath);
		try {
			loggedIn
				.query("INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (?, ?, ?, ?)")
				.run(3, "openai-codex", "oauth", "broker-openai-oauth");
		} finally {
			loggedIn.close();
		}
	}
}

function credentialRows(path: string): Array<Record<string, unknown>> {
	const database = new Database(path, { readonly: true });
	try {
		return database
			.query("SELECT provider, credential_type, data FROM auth_credentials ORDER BY provider, credential_type, data")
			.all() as Array<Record<string, unknown>>;
	} finally {
		database.close();
	}
}

function installGjcAuthSchema(
	database: Database,
	options: {
		readonly triggers?: readonly string[];
		readonly credentials?: readonly {
			readonly id: number;
			readonly provider: string;
			readonly credentialType: string;
			readonly data: string;
		}[];
	} = {},
): void {
	database.exec(
		"DROP TABLE IF EXISTS auth_credentials; DROP TABLE IF EXISTS oauth_refresh_leases; DROP TABLE IF EXISTS oauth_rejected_refresh_attempts;",
	);
	database.exec(`
		CREATE TABLE auth_credentials (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			provider TEXT NOT NULL,
			credential_type TEXT NOT NULL,
			data TEXT NOT NULL,
			identity_key TEXT DEFAULT NULL,
			revision INTEGER NOT NULL DEFAULT 1
		);
		CREATE TABLE oauth_refresh_leases (credential_id INTEGER NOT NULL, token_fingerprint TEXT NOT NULL);
		CREATE TABLE oauth_rejected_refresh_attempts (credential_id INTEGER NOT NULL, token_fingerprint TEXT NOT NULL);
	`);
	for (const trigger of options.triggers ?? []) database.exec(trigger);
	const insert = "INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (?, ?, ?, ?)";
	for (const credential of options.credentials ?? []) {
		database.query(insert).run(credential.id, credential.provider, credential.credentialType, credential.data);
	}
}

function credentialTriggers(path: string): Array<{ name: string; sql: string }> {
	const database = new Database(path, { readonly: true });
	try {
		return database
			.query(
				"SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND lower(tbl_name) = 'auth_credentials' ORDER BY name",
			)
			.all() as Array<{ name: string; sql: string }>;
	} finally {
		database.close();
	}
}

async function insertModelUsage(path: string, model: string): Promise<void> {
	const database = new Database(path);
	database.query("INSERT INTO model_usage VALUES (?, 1)").run(model);
	database.close();
}

async function treeDigest(root: string, excluded = new Set<string>()): Promise<string> {
	const files: Array<[string, string]> = [];
	const walk = async (directory: string, prefix = "") => {
		for (const name of (await readdir(directory)).sort()) {
			const path = join(directory, name);
			const relative = prefix ? `${prefix}/${name}` : name;
			const info = await lstat(path);
			if (info.isDirectory()) await walk(path, relative);
			else if (!excluded.has(relative))
				files.push([
					relative,
					createHash("sha256")
						.update(await readFile(path))
						.digest("hex"),
				]);
		}
	};
	await walk(root);
	return JSON.stringify(files);
}

async function fileDigest(path: string): Promise<string | undefined> {
	try {
		return createHash("sha256")
			.update(await readFile(path))
			.digest("hex");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
		throw error;
	}
}

async function fileSize(path: string): Promise<number | undefined> {
	try {
		return (await lstat(path)).size;
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
		throw error;
	}
}

async function waitForFile(path: string): Promise<void> {
	const deadline = Date.now() + 10_000;
	while (Date.now() < deadline) {
		if (await Bun.file(path).exists()) return;
		await Bun.sleep(10);
	}
	throw new Error(`timed out waiting for ${path}`);
}

async function runProvisionCrash(f: Fixture, marker: string, point: string): Promise<ReturnType<typeof Bun.spawn>> {
	const provisionUrl = new URL("../src/broker-agent/provision.ts", import.meta.url).href;
	const homeUrl = new URL("../../home/src/index.ts", import.meta.url).href;
	const script = `
		import { writeFileSync } from "node:fs";
		import { provisionBrokerAgent } from ${JSON.stringify(provisionUrl)};
		import { acquireLease } from ${JSON.stringify(homeUrl)};
		const lease = await acquireLease(${JSON.stringify(f.home)}, "broker");
		await provisionBrokerAgent({
			home: ${JSON.stringify(f.home)},
			agentDir: ${JSON.stringify(f.agentDir)},
			source: ${JSON.stringify(f.source)},
			mode: "force",
			lease,
			fault: (at) => {
				if (at === ${JSON.stringify(point)}) {
					writeFileSync(${JSON.stringify(marker)}, at);
					Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
				}
			},
		});
		await lease.release();
	`;
	const child = Bun.spawn([process.execPath, "--eval", script], {
		cwd: join(import.meta.dir, "../../.."),
		stdout: "pipe",
		stderr: "pipe",
		stdin: "ignore",
	});
	processes.push(child);
	await waitForFile(marker);
	return child;
}

describe("broker agent allowlist provisioning", () => {
	test("the exact allowlist is copied without modifying source or broker-local files", async () => {
		const f = await fixture();
		expect(BROKER_AGENT_ALLOWLIST.map(({ name, kind, required, form }) => ({ name, kind, required, form }))).toEqual([
			{ name: "agent.db", kind: "credentials", required: true, form: "sqlite" },
			{ name: "models.yml", kind: "model-config", required: false, form: "file" },
			{ name: "config.yml", kind: "model-config", required: false, form: "file" },
			{ name: "model-presets", kind: "model-presets", required: false, form: "group" },
		]);
		for (const [relative, contents] of [
			["sdk/broker.json", "broker-local-discovery"],
			["sessions/session.json", "broker-local-session"],
			["history.db", "broker-local-history"],
			["models.db", "broker-local-models"],
			["blobs/blob", "broker-local-blob"],
			["memories/note", "broker-local-memory"],
			["logs/run.log", "broker-local-log"],
			["secrets.yml", "broker-local-secret"],
			["not-allowlisted.yml", "source-only"],
		] as const) {
			const path = join(f.source, relative);
			await mkdir(join(path, ".."), { recursive: true });
			await writeFile(path, contents);
		}
		await mkdir(f.agentDir, { recursive: true, mode: 0o700 });
		await mkdir(join(f.agentDir, "sdk"), { recursive: true, mode: 0o700 });
		await writeFile(join(f.agentDir, "sdk", "broker.json"), "broker-local-discovery");
		await mkdir(join(f.agentDir, "sessions"), { recursive: true, mode: 0o700 });
		await writeFile(join(f.agentDir, "sessions", "session.json"), "broker-local-session");
		await writeFile(join(f.agentDir, "history.db"), "broker-local-history");
		await writeFile(join(f.agentDir, "models.db"), "broker-local-models");
		await mkdir(join(f.agentDir, "blobs"), { recursive: true, mode: 0o700 });
		await writeFile(join(f.agentDir, "blobs", "blob"), "broker-local-blob");
		await mkdir(join(f.agentDir, "memories"), { recursive: true, mode: 0o700 });
		await writeFile(join(f.agentDir, "memories", "note"), "broker-local-memory");
		await mkdir(join(f.agentDir, "logs"), { recursive: true, mode: 0o700 });
		await writeFile(join(f.agentDir, "logs", "run.log"), "broker-local-log");
		await writeFile(join(f.agentDir, "secrets.yml"), "broker-local-secret");
		const sourceBefore = await treeDigest(f.source);
		const sourceDbBefore = await lstat(join(f.source, "agent.db"));
		const result = await provision(f);
		const sourceAfter = await treeDigest(f.source);
		const sourceDbAfter = await lstat(join(f.source, "agent.db"));
		expect(result.status).toBe("ok");
		expect(sourceAfter).toBe(sourceBefore);
		expect(sourceDbAfter.ino).toBe(sourceDbBefore.ino);
		expect(sourceDbAfter.mode & 0o777).toBe(sourceDbBefore.mode & 0o777);
		expect(await readFile(join(f.agentDir, "sdk", "broker.json"), "utf8")).toBe("broker-local-discovery");
		expect(await readFile(join(f.agentDir, "sessions", "session.json"), "utf8")).toBe("broker-local-session");
		expect(await readFile(join(f.agentDir, "history.db"), "utf8")).toBe("broker-local-history");
		expect(await readFile(join(f.agentDir, "models.db"), "utf8")).toBe("broker-local-models");
		expect(await readFile(join(f.agentDir, "secrets.yml"), "utf8")).toBe("broker-local-secret");
		expect(await Bun.file(join(f.agentDir, "not-allowlisted.yml")).exists()).toBe(false);
		const dirInfo = await lstat(f.agentDir);
		expect(dirInfo.isSymbolicLink()).toBe(false);
		expect(dirInfo.mode & 0o777).toBe(0o700);
		for (const path of [
			join(f.agentDir, "agent.db"),
			join(f.agentDir, "models.yml"),
			join(f.agentDir, "config.yml"),
			join(f.agentDir, "model-presets", "state.json"),
		]) {
			const [copy, source] = await Promise.all([lstat(path), lstat(path.replace(f.agentDir, f.source))]);
			expect(copy.isSymbolicLink()).toBe(false);
			expect(copy.mode & 0o777).toBe(0o600);
			expect(copy.nlink).toBe(1);
			expect(copy.ino).not.toBe(source.ino);
		}
		expect((await lstat(join(f.agentDir, "model-presets"))).mode & 0o777).toBe(0o700);
		await assertAgentDb(join(f.agentDir, "agent.db"));
		expect(await credentialFingerprint(join(f.agentDir, "agent.db"))).toBe(
			await credentialFingerprint(join(f.source, "agent.db")),
		);
	});

	test("VACUUM INTO snapshots committed WAL credentials without changing the live source tree", async () => {
		const f = await fixture();
		const writerReady = join(f.root, "writer.ready");
		const writerScript = `
			import { writeFileSync } from "node:fs";
			import { Database } from "bun:sqlite";
			const db = new Database(${JSON.stringify(join(f.source, "agent.db"))});
			db.exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;");
			db.query("INSERT INTO auth_credentials VALUES ('provider-b', 'committed-wal-token')").run();
			writeFileSync(${JSON.stringify(writerReady)}, "ready");
			Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
		`;
		const writer = Bun.spawn([process.execPath, "--eval", writerScript], {
			stdout: "pipe",
			stderr: "pipe",
			stdin: "ignore",
		});
		processes.push(writer);
		await waitForFile(writerReady);
		const sidecars = new Set(["agent.db", "agent.db-wal", "agent.db-shm"]);
		const before = await treeDigest(f.source, sidecars);
		const dbBefore = await fileDigest(join(f.source, "agent.db"));
		const walBefore = await fileDigest(join(f.source, "agent.db-wal"));
		const shmBefore = await fileSize(join(f.source, "agent.db-shm"));
		const result = await provision(f);
		const after = await treeDigest(f.source, sidecars);
		expect(result.status).toBe("ok");
		expect(after).toBe(before);
		expect(await fileDigest(join(f.source, "agent.db"))).toBe(dbBefore);
		expect(await fileDigest(join(f.source, "agent.db-wal"))).toBe(walBefore);
		// SQLite readers may update ephemeral WAL read-marks in an existing shm file.
		expect(shmBefore).toBeDefined();
		expect(await fileSize(join(f.source, "agent.db-shm"))).toBe(shmBefore);
		const copied = new Database(join(f.agentDir, "agent.db"), { readonly: true });
		try {
			expect(copied.query("SELECT token FROM auth_credentials WHERE provider = 'provider-b'").get()).toEqual({
				token: "committed-wal-token",
			});
			expect(copied.query("PRAGMA integrity_check").get()).toEqual({ integrity_check: "ok" });
		} finally {
			copied.close();
		}
	});
	test("a WAL-only source does not acquire a new shared-memory sidecar", async () => {
		const f = await fixture();
		const writerReady = join(f.root, "wal-writer.ready");
		const writerScript = `
			import { writeFileSync } from "node:fs";
			import { Database } from "bun:sqlite";
			const db = new Database(${JSON.stringify(join(f.source, "agent.db"))});
			db.exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;");
			db.query("INSERT INTO auth_credentials VALUES ('provider-b', 'committed-wal-token')").run();
			writeFileSync(${JSON.stringify(writerReady)}, "ready");
			Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
		`;
		const writer = Bun.spawn([process.execPath, "--eval", writerScript], {
			stdout: "pipe",
			stderr: "pipe",
			stdin: "ignore",
		});
		processes.push(writer);
		await waitForFile(writerReady);
		writer.kill("SIGKILL");
		await writer.exited;
		await rm(join(f.source, "agent.db-shm"), { force: true });
		const sidecars = new Set(["agent.db", "agent.db-wal", "agent.db-shm"]);
		expect(await fileDigest(join(f.source, "agent.db-wal"))).toBeDefined();
		const dbBefore = await fileDigest(join(f.source, "agent.db"));
		const walBefore = await fileDigest(join(f.source, "agent.db-wal"));
		const restBefore = await treeDigest(f.source, sidecars);
		expect(await fileSize(join(f.source, "agent.db-shm"))).toBeUndefined();
		await provision(f);
		expect(await fileDigest(join(f.source, "agent.db"))).toBe(dbBefore);
		expect(await fileDigest(join(f.source, "agent.db-wal"))).toBe(walBefore);
		expect(await treeDigest(f.source, sidecars)).toBe(restBefore);
		expect(await fileSize(join(f.source, "agent.db-shm"))).toBeDefined();
		const copied = new Database(join(f.agentDir, "agent.db"), { readonly: true });
		try {
			expect(copied.query("SELECT token FROM auth_credentials WHERE provider = 'provider-b'").get()).toEqual({
				token: "committed-wal-token",
			});
		} finally {
			copied.close();
		}
	});

	test("update detects committed WAL-only credential changes and snapshots them without checkpointing", async () => {
		const f = await fixture();
		await provision(f);
		const writerReady = join(f.root, "update-writer.ready");
		const writerScript = `
			import { writeFileSync } from "node:fs";
			import { Database } from "bun:sqlite";
			const db = new Database(${JSON.stringify(join(f.source, "agent.db"))});
			db.exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;");
			db.query("UPDATE auth_credentials SET token = 'wal-only-source-token' WHERE provider = 'provider-a'").run();
			writeFileSync(${JSON.stringify(writerReady)}, "ready");
			Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
		`;
		const writer = Bun.spawn([process.execPath, "--eval", writerScript], {
			stdout: "pipe",
			stderr: "pipe",
			stdin: "ignore",
		});
		processes.push(writer);
		await waitForFile(writerReady);
		const databasePath = join(f.source, "agent.db");
		const walPath = `${databasePath}-wal`;
		const databaseBefore = await fileDigest(databasePath);
		const walBefore = await fileDigest(walPath);
		const shmSizeBefore = await fileSize(`${databasePath}-shm`);
		const drift = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(drift.entries.find((entry) => entry.name === "agent.db")?.state).toBe("source_changed");
		expect((await provision(f, "update")).status).toBe("ok");
		const copy = new Database(join(f.agentDir, "agent.db"), { readonly: true });
		try {
			expect(copy.query("SELECT token FROM auth_credentials WHERE provider = 'provider-a'").get()).toEqual({
				token: "wal-only-source-token",
			});
			expect(copy.query("PRAGMA integrity_check").get()).toEqual({ integrity_check: "ok" });
		} finally {
			copy.close();
		}
		expect(await fileDigest(databasePath)).toBe(databaseBefore);
		expect(await fileDigest(walPath)).toBe(walBefore);
		expect(await fileSize(`${databasePath}-shm`)).toBe(shmSizeBefore);
	});
	test("update preserves broker-refreshed credentials and only copies changed or missing entries", async () => {
		const f = await fixture();
		await provision(f);
		const sourceFingerprint = await credentialFingerprint(join(f.source, "agent.db"));
		await insertModelUsage(join(f.source, "agent.db"), "model-churn-only");
		expect(await credentialFingerprint(join(f.source, "agent.db"))).toBe(sourceFingerprint);
		expect((await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source })).entries[0]?.state).toBe(
			"in_sync",
		);
		await putCredential(join(f.agentDir, "agent.db"), "broker-refreshed-token");
		await writeFile(join(f.source, "models.yml"), "model: changed-source\n");
		const drift = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(drift.entries.find((entry) => entry.name === "agent.db")?.state).toBe("copy_changed");
		expect(drift.entries.find((entry) => entry.name === "models.yml")?.state).toBe("source_changed");
		const result = await provision(f, "update");
		expect(result.status).toBe("ok");
		const refreshed = new Database(join(f.agentDir, "agent.db"), { readonly: true });
		try {
			expect(refreshed.query("SELECT token FROM auth_credentials WHERE provider = 'provider-a'").get()).toEqual({
				token: "broker-refreshed-token",
			});
		} finally {
			refreshed.close();
		}
		expect(await readFile(join(f.agentDir, "models.yml"), "utf8")).toBe("model: changed-source\n");
		await rm(join(f.agentDir, "config.yml"));
		const missing = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(missing.entries.find((entry) => entry.name === "config.yml")?.state).toBe("missing_copy");
		await provision(f, "update");
		expect(await readFile(join(f.agentDir, "config.yml"), "utf8")).toBe("model: source-config\n");
	});

	test("force replaces changed copies while update keeps diverged or source-absent optional files", async () => {
		const f = await fixture();
		await provision(f);
		await writeFile(join(f.source, "models.yml"), "model: source-new\n");
		await writeFile(join(f.agentDir, "models.yml"), "model: broker-new\n");
		const diverged = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(diverged.entries.find((entry) => entry.name === "models.yml")?.state).toBe("diverged");
		await provision(f, "update");
		expect(await readFile(join(f.agentDir, "models.yml"), "utf8")).toBe("model: broker-new\n");
		await provision(f, "force");
		expect(await readFile(join(f.agentDir, "models.yml"), "utf8")).toBe("model: source-new\n");
		await rm(join(f.source, "config.yml"));
		const missingSource = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(missingSource.entries.find((entry) => entry.name === "config.yml")?.state).toBe("missing_source");
		await provision(f, "update");
		expect(await readFile(join(f.agentDir, "config.yml"), "utf8")).toBe("model: source-config\n");
	});

	test("refuses unsafe inputs, live brokers, and unheld leases before replacing target content", async () => {
		const f = await fixture();
		const missing = join(f.root, "missing-source");
		await mkdir(missing);
		const lease = await acquireLease(f.home, "broker");
		try {
			await expect(
				provisionBrokerAgent({ home: f.home, agentDir: f.agentDir, source: missing, mode: "force", lease }),
			).rejects.toMatchObject({
				code: "agent_source_missing",
			});
			expect(await Bun.file(f.agentDir).exists()).toBe(false);
			await expect(
				provisionBrokerAgent({
					home: f.home,
					agentDir: f.agentDir,
					source: f.source,
					mode: "force",
					lease: {} as never,
				}),
			).rejects.toMatchObject({ code: "broker_lease_required" });
		} finally {
			await lease.release();
		}
		await writeFile(join(f.source, "config.yml"), "auth:\n  broker:\n    url: ws://127.0.0.1:9000\n");
		await expect(provision(f)).rejects.toMatchObject({ code: "agent_source_live_link" });
		expect(await Bun.file(f.agentDir).exists()).toBe(false);
	});
	test("a malformed provision manifest refuses before replacing the committed target", async () => {
		const f = await fixture();
		await provision(f);
		const oldFingerprint = await credentialFingerprint(join(f.agentDir, "agent.db"));
		await putCredential(join(f.source, "agent.db"), "new-source-token");
		await writeFile(homeLayout(f.home).brokerProvisionManifest, "{}\n", { mode: 0o600 });
		const lease = await acquireLease(f.home, "broker");
		try {
			await expect(
				provisionBrokerAgent({ home: f.home, agentDir: f.agentDir, source: f.source, mode: "force", lease }),
			).rejects.toMatchObject({ code: "broker_agent_unrecoverable" });
		} finally {
			await lease.release();
		}
		expect(await credentialFingerprint(join(f.agentDir, "agent.db"))).toBe(oldFingerprint);
	});
	test("refuses a source that is the target or is nested inside the gateway home without changing it", async () => {
		const same = await fixture();
		const sameBefore = await treeDigest(same.source);
		const sameLease = await acquireLease(same.home, "broker");
		try {
			await expect(
				provisionBrokerAgent({
					home: same.home,
					agentDir: same.source,
					source: same.source,
					mode: "force",
					lease: sameLease,
				}),
			).rejects.toMatchObject({ code: "agent_source_live_link" });
		} finally {
			await sameLease.release();
		}
		expect(await treeDigest(same.source)).toBe(sameBefore);

		const nested = await fixture();
		const nestedSource = join(nested.home, "operator-agent");
		await mkdir(nestedSource);
		const nestedLease = await acquireLease(nested.home, "broker");
		try {
			await expect(
				provisionBrokerAgent({
					home: nested.home,
					agentDir: nested.agentDir,
					source: nestedSource,
					mode: "force",
					lease: nestedLease,
				}),
			).rejects.toMatchObject({ code: "agent_source_live_link" });
		} finally {
			await nestedLease.release();
		}
		expect(await Bun.file(nested.agentDir).exists()).toBe(false);
	});

	test("refuses symlinked targets or entries and a live discovery owner", async () => {
		const f = await fixture();
		await mkdir(f.agentDir, { recursive: true, mode: 0o700 });
		await writeFile(join(f.agentDir, "models.yml"), "old\n");
		await rm(join(f.agentDir, "models.yml"));
		await symlink(join(f.source, "models.yml"), join(f.agentDir, "models.yml"));
		await expect(provision(f)).rejects.toMatchObject({ code: "broker_agent_symlink" });
		await rm(join(f.agentDir, "models.yml"));
		const otherTarget = join(f.root, "other-agent");
		await mkdir(otherTarget);
		const linkedAgent = join(f.root, "linked-agent");
		await symlink(otherTarget, linkedAgent);
		const lease = await acquireLease(f.home, "broker");
		try {
			await expect(
				provisionBrokerAgent({ home: f.home, agentDir: linkedAgent, source: f.source, mode: "force", lease }),
			).rejects.toMatchObject({ code: "broker_agent_invalid_target" });
		} finally {
			await lease.release();
		}
		const sdk = join(f.agentDir, "sdk");
		await mkdir(sdk, { recursive: true });
		await writeFile(
			join(sdk, "broker.json"),
			JSON.stringify({
				protocolVersion: 3,
				host: "127.0.0.1",
				url: "ws://127.0.0.1:7777",
				token: "not-a-secret-fixture",
				pid: process.pid,
				heartbeatAt: Date.now(),
			}),
		);
		await expect(provision(f)).rejects.toMatchObject({ code: "broker_still_running" });
	});

	test("explicit dataSource supplies agent.db while source supplies configuration entries", async () => {
		const f = await fixture();
		const dataSource = join(f.root, "recorded-data-source");
		await mkdir(dataSource);
		const database = new Database(join(dataSource, "agent.db"));
		database.exec(
			"CREATE TABLE auth_credentials (provider TEXT, token TEXT); INSERT INTO auth_credentials VALUES ('data-source-provider', 'data-source-token');",
		);
		database.close();
		await rm(join(f.source, "agent.db"));
		const lease = await acquireLease(f.home, "broker");
		try {
			await provisionBrokerAgent({
				home: f.home,
				agentDir: f.agentDir,
				source: f.source,
				dataSource,
				mode: "force",
				lease,
			});
		} finally {
			await lease.release();
		}
		const brokerDb = new Database(join(f.agentDir, "agent.db"), { readonly: true });
		try {
			expect(brokerDb.query("SELECT provider, token FROM auth_credentials").all()).toEqual([
				{ provider: "data-source-provider", token: "data-source-token" },
			]);
		} finally {
			brokerDb.close();
		}
		const manifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
			source: string;
			dataSource: string;
		};
		expect(manifest.source).toBe(f.source);
		expect(manifest.dataSource).toBe(dataSource);
	});

	test("default and XDG source resolution preserve explicit --from paths", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-agent-xdg-"));
		roots.push(root);
		const home = join(root, "user");
		const xdg = join(root, "xdg");
		const source = resolveBrokerAgentSource(undefined, home);
		await mkdir(join(xdg, "gjc"), { recursive: true });
		expect(source).toBe(join(home, ".gjc", "agent"));
		expect(resolveBrokerAgentDataSource(source, { homeDirectory: home, xdgDataHome: xdg, platform: "linux" })).toBe(
			join(xdg, "gjc"),
		);
		expect(resolveBrokerAgentDataSource(source, { homeDirectory: home, xdgDataHome: xdg, platform: "win32" })).toBe(
			source,
		);
		// Without XDG_DATA_HOME gjc keeps agent.db in ~/.gjc/agent, even when
		// ~/.local/share/gjc exists for its installer releases.
		await mkdir(join(home, ".local", "share", "gjc", "releases"), { recursive: true });
		expect(resolveBrokerAgentDataSource(source, { homeDirectory: home, xdgDataHome: "", platform: "linux" })).toBe(
			source,
		);
		expect(resolveBrokerAgentSource(join(root, "custom"), home)).toBe(join(root, "custom"));
	});

	test("a process crash after staging leaves the current generation intact and removes the orphan", async () => {
		const f = await fixture();
		await provision(f);
		const oldManifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
			genId: string;
		};
		const oldFingerprint = await credentialFingerprint(join(f.agentDir, "agent.db"));
		await putCredential(join(f.source, "agent.db"), "uncommitted-source-token");
		const marker = join(f.root, "staging-crash.marker");
		const child = await runProvisionCrash(f, marker, "after_staging");
		child.kill("SIGKILL");
		await child.exited;
		expect(child.signalCode).toBe("SIGKILL");
		const provisionDir = homeLayout(f.home).brokerProvisionDir;
		expect((await readdir(provisionDir)).some((name) => name.startsWith("gen-"))).toBe(true);
		const lease = await acquireLease(f.home, "broker");
		try {
			expect(await recoverProvision(f.home, f.agentDir, lease)).toBe("none");
		} finally {
			await lease.release();
		}
		expect((await readdir(provisionDir)).some((name) => name.startsWith("gen-"))).toBe(false);
		expect(await credentialFingerprint(join(f.agentDir, "agent.db"))).toBe(oldFingerprint);
		expect(JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")).genId).toBe(
			oldManifest.genId,
		);
	});
	test("process crashes at swap boundaries restore exactly one committed generation", async () => {
		const points = [
			"after_journal",
			"after_old_agent.db",
			"after_new_agent.db",
			"after_old_models.yml",
			"after_new_models.yml",
			"after_old_config.yml",
			"after_new_config.yml",
			"after_old_model-presets",
			"after_new_model-presets",
			"before_manifest",
			"after_manifest",
		] as const;
		for (const point of points) {
			const f = await fixture();
			await provision(f);
			const manifestPath = homeLayout(f.home).brokerProvisionManifest;
			const oldManifest = JSON.parse(await readFile(manifestPath, "utf8")) as { genId: string };
			const oldCredentialFingerprint = await credentialFingerprint(join(f.agentDir, "agent.db"));
			await putCredential(join(f.source, "agent.db"), `token-${point}`);
			await writeFile(join(f.source, "models.yml"), `model: ${point}\n`);
			const child = await runProvisionCrash(f, join(f.root, "crash.marker"), point);
			child.kill("SIGKILL");
			await child.exited;
			expect(child.signalCode).toBe("SIGKILL");
			const lease = await acquireLease(f.home, "broker");
			try {
				const recovery = await recoverProvision(f.home, f.agentDir, lease);
				if (point === "after_manifest") {
					expect(recovery).toBe("finished");
					expect(await credentialFingerprint(join(f.agentDir, "agent.db"))).not.toBe(oldCredentialFingerprint);
					expect(JSON.parse(await readFile(manifestPath, "utf8")).genId).not.toBe(oldManifest.genId);
					expect(await readFile(join(f.agentDir, "models.yml"), "utf8")).toBe(`model: ${point}\n`);
				} else {
					expect(recovery).toBe("rolled_back");
					expect(await credentialFingerprint(join(f.agentDir, "agent.db"))).toBe(oldCredentialFingerprint);
					expect(JSON.parse(await readFile(manifestPath, "utf8")).genId).toBe(oldManifest.genId);
					expect(await readFile(join(f.agentDir, "models.yml"), "utf8")).toBe("model: source-model\n");
				}
				expect(await Bun.file(join(f.home, "broker", "provision", "journal.json")).exists()).toBe(false);
			} finally {
				await lease.release();
			}
		}
	});
	test("head recovery rolls back an authentic base-format journal after recovering a hot SQLite rollback journal", async () => {
		const f = await fixture();
		await provision(f);
		const manifestPath = homeLayout(f.home).brokerProvisionManifest;
		const oldManifest = JSON.parse(await readFile(manifestPath, "utf8")) as { genId: string };
		const oldFingerprint = await credentialFingerprint(join(f.agentDir, "agent.db"));
		const marker = join(f.root, "hot-journal.ready");
		const hotWriter = Bun.spawn(
			[
				process.execPath,
				"--eval",
				`
				import { readFileSync, writeFileSync } from "node:fs";
				import { Database } from "bun:sqlite";
				const dbPath = ${JSON.stringify(join(f.agentDir, "agent.db"))};
				const db = new Database(dbPath);
				db.exec("PRAGMA journal_mode=DELETE");
				db.exec("PRAGMA cache_size=1");
				db.exec("PRAGMA cache_spill=ON");
				db.exec("PRAGMA synchronous=FULL");
				db.exec("BEGIN IMMEDIATE");
				db.exec("UPDATE auth_credentials SET token = 'uncommitted-token'");
				// Wait for SQLite to spill the modified credential page into the main file so the
				// hot rollback journal has an observable uncommitted page to roll back on every OS.
				let spilled = false;
				for (let i = 0; i < 50000 && !spilled; i++) {
					db.query("INSERT INTO model_usage VALUES (?, ?)").run("x".repeat(100), i);
					if ((i + 1) % 1000 === 0) {
						try {
							spilled = readFileSync(dbPath).includes("uncommitted-token");
						} catch {}
					}
				}
				if (!spilled) throw new Error("hot journal setup did not spill the uncommitted credential page");
				writeFileSync(${JSON.stringify(marker)}, "ready");
				Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
			`,
			],
			{ stdout: "pipe", stderr: "pipe", stdin: "ignore" },
		);
		processes.push(hotWriter);
		await waitForFile(marker);
		hotWriter.kill("SIGKILL");
		await hotWriter.exited;
		const sidecar = join(f.agentDir, "agent.db-journal");
		expect(await Bun.file(sidecar).exists()).toBe(true);
		expect((await readFile(join(f.agentDir, "agent.db"))).includes(Buffer.from("uncommitted-token"))).toBe(true);

		await putCredential(join(f.source, "agent.db"), "base-journal-new-token");
		const layout = homeLayout(f.home);
		const genId = "base01";
		const stagedDir = join(layout.brokerProvisionDir, `gen-${genId}`);
		const prevDir = join(layout.brokerProvisionDir, `prev-${genId}`);
		await mkdir(stagedDir, { mode: 0o700 });
		await mkdir(prevDir, { mode: 0o700 });
		await snapshotAgentDbWithoutRotatingCredentials(join(f.source, "agent.db"), join(stagedDir, "agent.db"));
		const stagedInfo = await lstat(join(stagedDir, "agent.db"));
		const original: Record<string, { dev: number; ino: number; size: number } | null> = {};
		for (const name of ["agent.db", "agent.db-wal", "agent.db-shm"] as const) {
			try {
				const info = await lstat(join(f.agentDir, name));
				original[name] = { dev: info.dev, ino: info.ino, size: info.size };
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
				original[name] = null;
			}
		}
		// Emulate a base-version swap interrupted after installing the new database but before
		// manifest publication. Its journal shape has no agent.db-journal component identity,
		// and the hot journal left beside the old database stays unrecorded in the target.
		for (const name of ["agent.db", "agent.db-wal", "agent.db-shm"] as const) {
			if (original[name] !== null) await rename(join(f.agentDir, name), join(prevDir, name));
		}
		await rename(join(stagedDir, "agent.db"), join(f.agentDir, "agent.db"));
		await writeFile(
			join(layout.brokerProvisionDir, "journal.json"),
			`${JSON.stringify(
				{
					version: 1,
					genId,
					phase: "swap",
					selected: ["agent.db"],
					stagedDir,
					prevDir,
					entries: {
						"agent.db": {
							original,
							stagedIdentity: { dev: stagedInfo.dev, ino: stagedInfo.ino, size: stagedInfo.size },
						},
					},
				},
				null,
				2,
			)}`,
			{ mode: 0o600 },
		);
		expect((await lstat(join(f.agentDir, "agent.db"))).ino).toBe(stagedInfo.ino);
		const lease = await acquireLease(f.home, "broker");
		try {
			expect(await recoverProvision(f.home, f.agentDir, lease)).toBe("rolled_back");
		} finally {
			await lease.release();
		}
		expect(await credentialFingerprint(join(f.agentDir, "agent.db"))).toBe(oldFingerprint);
		const restored = new Database(join(f.agentDir, "agent.db"), { readonly: true });
		try {
			expect(restored.query("SELECT token FROM auth_credentials WHERE provider = 'provider-a'").get()).toEqual({
				token: "source-token",
			});
			expect(restored.query("SELECT count(*) AS count FROM model_usage").get()).toEqual({ count: 1 });
		} finally {
			restored.close();
		}
		expect(await Bun.file(sidecar).exists()).toBe(false);
		expect(JSON.parse(await readFile(manifestPath, "utf8")).genId).toBe(oldManifest.genId);
		expect(await Bun.file(join(layout.brokerProvisionDir, "journal.json")).exists()).toBe(false);
		expect(await lstat(stagedDir).catch(() => undefined)).toBeUndefined();
		expect(await lstat(prevDir).catch(() => undefined)).toBeUndefined();
	});
	test("moving the old WAL sidecar and recovering restores its original database pair", async () => {
		const f = await fixture();
		await provision(f);
		const marker = join(f.root, "target-writer.ready");
		const writerScript = `
			import { writeFileSync } from "node:fs";
			import { Database } from "bun:sqlite";
			const db = new Database(${JSON.stringify(join(f.agentDir, "agent.db"))});
			db.exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;");
			db.query("UPDATE auth_credentials SET token = 'broker-side-wal-token'").run();
			writeFileSync(${JSON.stringify(marker)}, "ready");
			Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
		`;
		const writer = Bun.spawn([process.execPath, "--eval", writerScript], {
			stdout: "pipe",
			stderr: "pipe",
			stdin: "ignore",
		});
		processes.push(writer);
		await waitForFile(marker);
		writer.kill("SIGKILL");
		await writer.exited;
		const walPath = join(f.agentDir, "agent.db-wal");
		const walBefore = await fileDigest(walPath);
		const walInfo = await lstat(walPath);
		expect(walBefore).toBeDefined();
		const child = await runProvisionCrash(f, join(f.root, "provision-crash.marker"), "after_old_agent.db-wal");
		child.kill("SIGKILL");
		await child.exited;
		expect(child.signalCode).toBe("SIGKILL");
		const lease = await acquireLease(f.home, "broker");
		try {
			expect(await recoverProvision(f.home, f.agentDir, lease)).toBe("rolled_back");
		} finally {
			await lease.release();
		}
		const restored = new Database(join(f.agentDir, "agent.db"), { readonly: true });
		try {
			expect(restored.query("SELECT token FROM auth_credentials WHERE provider = 'provider-a'").get()).toEqual({
				token: "broker-side-wal-token",
			});
			expect(restored.query("PRAGMA integrity_check").get()).toEqual({ integrity_check: "ok" });
		} finally {
			restored.close();
		}
		expect(await fileDigest(walPath)).toBe(walBefore);
		expect((await lstat(walPath)).ino).toBe(walInfo.ino);
	});
	test("rollback validates the whole journal before changing a target with an anomalous entry", async () => {
		const f = await fixture();
		await provision(f);
		const marker = join(f.root, "anomaly-crash.marker");
		const child = await runProvisionCrash(f, marker, "after_old_agent.db");
		child.kill("SIGKILL");
		await child.exited;
		const journalPath = join(f.home, "broker", "provision", "journal.json");
		const journal = JSON.parse(await readFile(journalPath, "utf8")) as { prevDir: string };
		const previousDb = join(journal.prevDir, "agent.db");
		expect(await Bun.file(join(f.agentDir, "agent.db")).exists()).toBe(false);
		expect(await Bun.file(previousDb).exists()).toBe(true);
		await writeFile(join(f.agentDir, "models.yml"), "model: tampered\n");
		const lease = await acquireLease(f.home, "broker");
		try {
			await expect(recoverProvision(f.home, f.agentDir, lease)).rejects.toMatchObject({
				code: "broker_agent_unrecoverable",
			});
		} finally {
			await lease.release();
		}
		expect(await Bun.file(join(f.agentDir, "agent.db")).exists()).toBe(false);
		expect(await Bun.file(previousDb).exists()).toBe(true);
		expect(await readFile(join(f.agentDir, "models.yml"), "utf8")).toBe("model: tampered\n");
		expect(await Bun.file(journalPath).exists()).toBe(true);
	});

	test("thrown faults recover before and after manifest publication at every phase boundary", async () => {
		for (const point of [
			"after_staging",
			"after_journal",
			"after_old_agent.db",
			"after_new_agent.db",
			"after_new_model-presets",
			"before_manifest",
			"after_manifest",
		] as const) {
			const f = await fixture();
			await provision(f);
			const oldManifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
				genId: string;
			};
			const oldFingerprint = await credentialFingerprint(join(f.agentDir, "agent.db"));
			await putCredential(join(f.source, "agent.db"), `token-${point}`);
			await writeFile(join(f.source, "models.yml"), `model: ${point}\n`);
			const lease = await acquireLease(f.home, "broker");
			try {
				const run = () =>
					provisionBrokerAgent({
						home: f.home,
						agentDir: f.agentDir,
						source: f.source,
						mode: "force",
						lease,
						fault: (at) => {
							if (at === point) throw new Error(`injected ${point}`);
						},
					});
				if (point === "after_manifest") {
					const result = await run();
					expect(result.status).toBe("ok");
					expect(await credentialFingerprint(join(f.agentDir, "agent.db"))).not.toBe(oldFingerprint);
					expect(JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")).genId).not.toBe(
						oldManifest.genId,
					);
					expect(await readFile(join(f.agentDir, "models.yml"), "utf8")).toBe(`model: ${point}\n`);
				} else {
					await expect(run()).rejects.toMatchObject({ code: "broker_agent_failed_restored" });
					expect(await credentialFingerprint(join(f.agentDir, "agent.db"))).toBe(oldFingerprint);
					expect(JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")).genId).toBe(
						oldManifest.genId,
					);
					expect(await readFile(join(f.agentDir, "models.yml"), "utf8")).toBe("model: source-model\n");
				}
				expect(await Bun.file(join(f.home, "broker", "provision", "journal.json")).exists()).toBe(false);
			} finally {
				await lease.release();
			}
		}
	});

	test("rotating OAuth credentials are filtered out during provision", async () => {
		const f = await fixture();
		// Create a source agent.db with rotating OAuth credentials
		const sourceDb = new Database(join(f.source, "agent.db"));
		sourceDb.query("DELETE FROM auth_credentials").run();
		// Add a rotating OAuth provider credential (anthropic)
		sourceDb.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)").run("anthropic", "anthropic-token");
		// Add another rotating OAuth provider credential (openai-codex)
		sourceDb
			.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)")
			.run("openai-codex", "openai-codex-token");
		// GitLab Duo OAuth refresh replaces and invalidates the previous token pair too.
		sourceDb
			.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)")
			.run("gitlab-duo", "gitlab-duo-token");
		// Add a non-rotating credential (should be kept)
		sourceDb.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)").run("github", "github-token");
		sourceDb.close();

		const filtered: string[] = [];
		const lease = await acquireLease(f.home, "broker");
		try {
			await provisionBrokerAgent({
				home: f.home,
				agentDir: f.agentDir,
				source: f.source,
				mode: "force",
				lease,
				onFilteredCredentials: (providers) => filtered.push(...providers),
			});
		} finally {
			await lease.release();
		}

		// Verify that rotating OAuth credentials were filtered
		expect(filtered.sort()).toEqual(["anthropic", "gitlab-duo", "openai-codex"]);

		// Verify the broker agent.db does not contain the filtered credentials
		const brokerDb = new Database(join(f.agentDir, "agent.db"), { readonly: true });
		try {
			const anthropic = brokerDb.query("SELECT token FROM auth_credentials WHERE provider = 'anthropic'").get() as
				| { token: unknown }
				| undefined;
			const openaiCodex = brokerDb.query("SELECT token FROM auth_credentials WHERE provider = 'openai-codex'").get() as
				| { token: unknown }
				| undefined;
			const gitlabDuo = brokerDb.query("SELECT token FROM auth_credentials WHERE provider = 'gitlab-duo'").get() as
				| { token: unknown }
				| undefined;
			const github = brokerDb.query("SELECT token FROM auth_credentials WHERE provider = 'github'").get() as
				| { token: unknown }
				| undefined;

			expect(anthropic).toBeNull();
			expect(openaiCodex).toBeNull();
			expect(gitlabDuo).toBeNull();
			expect(github?.token).toBe("github-token");
		} finally {
			brokerDb.close();
		}
	});

	test("re-provision keeps the broker's own OAuth login without clobbering operator rows (gjc schema)", async () => {
		const f = await fixture();
		const schema =
			"DROP TABLE auth_credentials; CREATE TABLE auth_credentials (id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL, credential_type TEXT NOT NULL, data TEXT NOT NULL, identity_key TEXT DEFAULT NULL, revision INTEGER NOT NULL DEFAULT 1);";
		const sourceDb = new Database(join(f.source, "agent.db"));
		sourceDb.exec(schema);
		const insert = "INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (?, ?, ?, ?)";
		sourceDb.query(insert).run(1, "anthropic", "api_key", "operator-anthropic-key");
		sourceDb.query(insert).run(2, "anthropic", "oauth", "operator-anthropic-oauth");
		sourceDb.query(insert).run(3, "github", "api_key", "operator-github-key");
		sourceDb.close();

		const provision = async () => {
			const lease = await acquireLease(f.home, "broker");
			try {
				return await provisionBrokerAgent({
					home: f.home,
					agentDir: f.agentDir,
					source: f.source,
					mode: "force",
					lease,
				});
			} finally {
				await lease.release();
			}
		};
		const rows = () => {
			const db = new Database(join(f.agentDir, "agent.db"), { readonly: true });
			try {
				return db
					.query(
						"SELECT provider, credential_type, data FROM auth_credentials ORDER BY provider, credential_type, data",
					)
					.all();
			} finally {
				db.close();
			}
		};
		const { brokerAgentDrift } = await import("../src/broker-agent/drift");
		const agentDbState = async () =>
			(await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source })).entries.find(
				(entry) => entry.name === "agent.db",
			)?.state;

		await provision();
		expect(rows()).toEqual([
			{ provider: "anthropic", credential_type: "api_key", data: "operator-anthropic-key" },
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);

		// The broker logs in on its own after provisioning.
		const brokerDb = new Database(join(f.agentDir, "agent.db"));
		brokerDb
			.query("INSERT INTO auth_credentials (provider, credential_type, data) VALUES (?, ?, ?)")
			.run("anthropic", "oauth", "broker-anthropic-oauth");
		const brokerRowId = (brokerDb.query("SELECT last_insert_rowid() AS id").get() as { id: number }).id;
		brokerDb.close();
		expect(await agentDbState()).toBe("in_sync");

		// Token rotation in either store is not drift.
		const rotated = new Database(join(f.agentDir, "agent.db"));
		rotated
			.query("UPDATE auth_credentials SET data = 'broker-anthropic-oauth-rotated' WHERE credential_type = 'oauth'")
			.run();
		rotated.close();
		const operator = new Database(join(f.source, "agent.db"));
		operator
			.query("UPDATE auth_credentials SET data = 'operator-anthropic-oauth-rotated' WHERE credential_type = 'oauth'")
			.run();
		operator.close();
		expect(await agentDbState()).toBe("in_sync");

		// The operator adds a credential whose rowid equals the broker's login row.
		const added = new Database(join(f.source, "agent.db"));
		added.query(insert).run(brokerRowId, "openrouter", "api_key", "operator-openrouter-key");
		added.close();
		expect(await agentDbState()).toBe("source_changed");

		await provision();
		expect(rows()).toEqual([
			{ provider: "anthropic", credential_type: "api_key", data: "operator-anthropic-key" },
			{ provider: "anthropic", credential_type: "oauth", data: "broker-anthropic-oauth-rotated" },
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
			{ provider: "openrouter", credential_type: "api_key", data: "operator-openrouter-key" },
		]);
		expect(await agentDbState()).toBe("in_sync");
	});

	test("drift is in_sync right after filtered provision", async () => {
		const f = await fixture();
		// Create a source agent.db with rotating OAuth credentials
		const sourceDb = new Database(join(f.source, "agent.db"));
		sourceDb.query("DELETE FROM auth_credentials").run();
		// Add a rotating OAuth provider credential (anthropic)
		sourceDb.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)").run("anthropic", "anthropic-token");
		// Add a non-rotating credential (should be kept)
		sourceDb.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)").run("github", "github-token");
		sourceDb.close();

		const lease = await acquireLease(f.home, "broker");
		try {
			// Provision the broker
			await provisionBrokerAgent({
				home: f.home,
				agentDir: f.agentDir,
				source: f.source,
				mode: "force",
				lease,
			});

			// Check drift - should be in_sync
			const { brokerAgentDrift } = await import("../src/broker-agent/drift");
			const drift = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
			const agentDbEntry = drift.entries.find((e: any) => e.name === "agent.db");
			expect(agentDbEntry?.state).toBe("in_sync");
		} finally {
			await lease.release();
		}
	});

	test("type-less legacy schema token rotation remains in_sync and needs no update", async () => {
		const f = await fixture();
		const sourceDb = new Database(join(f.source, "agent.db"));
		sourceDb.query("DELETE FROM auth_credentials").run();
		sourceDb.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)").run("anthropic", "anthropic-token");
		sourceDb.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)").run("github", "github-token");
		sourceDb.close();

		await provision(f, "force");
		const state = async () =>
			(await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source })).entries.find(
				(entry) => entry.name === "agent.db",
			)?.state;
		expect(await state()).toBe("in_sync");

		const rotated = new Database(join(f.source, "agent.db"));
		rotated.query("UPDATE auth_credentials SET token = 'anthropic-token-rotated' WHERE provider = 'anthropic'").run();
		rotated.close();

		expect(await state()).toBe("in_sync");
		expect((await provision(f, "update")).status).toBe("nothing_to_do");
		const brokerDb = new Database(join(f.agentDir, "agent.db"), { readonly: true });
		try {
			expect(brokerDb.query("SELECT provider, token FROM auth_credentials ORDER BY provider").all()).toEqual([
				{ provider: "github", token: "github-token" },
			]);
		} finally {
			brokerDb.close();
		}
	});

	test("update with unchanged source returns nothing_to_do", async () => {
		const f = await fixture();
		// Create a source agent.db
		const sourceDb = new Database(join(f.source, "agent.db"));
		sourceDb.query("DELETE FROM auth_credentials").run();
		sourceDb.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)").run("github", "github-token");
		sourceDb.close();

		const lease = await acquireLease(f.home, "broker");
		try {
			// First provision
			const result1 = await provisionBrokerAgent({
				home: f.home,
				agentDir: f.agentDir,
				source: f.source,
				mode: "force",
				lease,
			});
			expect(result1.status).toBe("ok");

			// Second provision with update mode, source unchanged
			const result2 = await provisionBrokerAgent({
				home: f.home,
				agentDir: f.agentDir,
				source: f.source,
				mode: "update",
				lease,
			});
			expect(result2.status).toBe("nothing_to_do");
		} finally {
			await lease.release();
		}
	});

	test.each([
		"update",
		"force",
	] as const)("legacy full-copy rotating OAuth rows are discarded during %s provisioning", async (mode) => {
		const f = await fixture();
		await seedLegacyProvision(f, { brokerLogin: true });

		const result = await provision(f, mode);
		expect(result.status).toBe("ok");
		// Version 2 manifests have no durable per-row provenance, so even a row absent from
		// the current operator source (the broker-added openai-codex login here) is ambiguous
		// with a stale copied operator row and must be re-authenticated by the broker.
		expect(credentialRows(join(f.agentDir, "agent.db"))).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);
		expect(credentialRows(join(f.source, "agent.db"))).toContainEqual({
			provider: "anthropic",
			credential_type: "oauth",
			data: "operator-anthropic-oauth",
		});
		const manifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
			version: number;
		};
		expect(manifest.version).toBe(3);
		const drift = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(drift.entries.find((entry) => entry.name === "agent.db")?.state).toBe("in_sync");
	});

	test("legacy v2 migration removes the replaced credential database and sidecars from the retained previous generation", async () => {
		const f = await fixture();
		await seedLegacyProvision(f);
		const marker = join(f.root, "legacy-writer.ready");
		const writerScript = `
			import { writeFileSync } from "node:fs";
			import { Database } from "bun:sqlite";
			const db = new Database(${JSON.stringify(join(f.agentDir, "agent.db"))});
			db.exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;");
			db.query("UPDATE auth_credentials SET data = 'stale-copied-oauth-with-wal' WHERE provider = 'anthropic'").run();
			writeFileSync(${JSON.stringify(marker)}, "ready");
			Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
		`;
		const writer = Bun.spawn([process.execPath, "--eval", writerScript], {
			stdout: "pipe",
			stderr: "pipe",
			stdin: "ignore",
		});
		processes.push(writer);
		await waitForFile(marker);
		writer.kill("SIGKILL");
		await writer.exited;
		expect(await fileDigest(join(f.agentDir, "agent.db-wal"))).toBeDefined();
		expect(await fileDigest(join(f.agentDir, "agent.db-shm"))).toBeDefined();

		const result = await provision(f, "update");
		expect(result.status).toBe("ok");
		const previousDir = join(homeLayout(f.home).brokerProvisionDir, "previous");
		for (const name of ["agent.db", "agent.db-wal", "agent.db-shm", "agent.db-journal"])
			expect(await Bun.file(join(previousDir, name)).exists()).toBe(false);
		expect((await readdir(previousDir)).filter((name) => name.startsWith("agent.db"))).toEqual([]);
		expect(await Bun.file(join(f.agentDir, "agent.db-wal")).exists()).toBe(false);
		expect(credentialRows(join(f.agentDir, "agent.db"))).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);
	});

	test.each([
		["rotated", "force"],
		["deleted", "force"],
		["rotated", "update"],
		["deleted", "update"],
	] as const)("absent manifest discards a stale copied OAuth row after %s source credential during %s", async (change, mode) => {
		const f = await fixture();
		await seedLegacyProvision(f, { brokerLogin: true });
		await rm(homeLayout(f.home).brokerProvisionManifest);
		const sourceDb = new Database(join(f.source, "agent.db"));
		try {
			if (change === "rotated") {
				sourceDb
					.query("UPDATE auth_credentials SET data = 'operator-anthropic-oauth-rotated' WHERE provider = 'anthropic'")
					.run();
			} else {
				sourceDb.query("DELETE FROM auth_credentials WHERE provider = 'anthropic'").run();
			}
		} finally {
			sourceDb.close();
		}

		const result = await provision(f, mode);
		expect(result.status).toBe("ok");
		expect(credentialRows(join(f.agentDir, "agent.db"))).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);
		const manifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
			version: number;
		};
		expect(manifest.version).toBe(3);
		const drift = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(drift.entries.find((entry) => entry.name === "agent.db")?.state).toBe("in_sync");
	});

	test("legacy v2 migration discards a stale copied OAuth row after broker divergence and operator rotation", async () => {
		const f = await fixture();
		await seedLegacyProvision(f);
		// The broker database diverged from the legacy full-copy fingerprint (for example through
		// a broker-side OAuth refresh), and the operator rotated or deleted its source row.
		const brokerDb = new Database(join(f.agentDir, "agent.db"));
		try {
			brokerDb.query("UPDATE auth_credentials SET data = 'stale-rotated-copy' WHERE provider = 'anthropic'").run();
		} finally {
			brokerDb.close();
		}
		const sourceDb = new Database(join(f.source, "agent.db"));
		try {
			sourceDb
				.query("UPDATE auth_credentials SET data = 'operator-anthropic-oauth-rotated' WHERE provider = 'anthropic'")
				.run();
		} finally {
			sourceDb.close();
		}

		const result = await provision(f, "update");
		expect(result.status).toBe("ok");
		expect(credentialRows(join(f.agentDir, "agent.db"))).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);
		expect(credentialRows(join(f.source, "agent.db"))).toContainEqual({
			provider: "anthropic",
			credential_type: "oauth",
			data: "operator-anthropic-oauth-rotated",
		});
		const manifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
			version: number;
		};
		expect(manifest.version).toBe(3);
		const drift = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(drift.entries.find((entry) => entry.name === "agent.db")?.state).toBe("in_sync");
	});

	test("legacy v2 migration discards a stale copied OAuth row deleted from the operator source", async () => {
		const f = await fixture();
		await seedLegacyProvision(f);
		const brokerDb = new Database(join(f.agentDir, "agent.db"));
		try {
			brokerDb.query("UPDATE auth_credentials SET data = 'stale-rotated-copy' WHERE provider = 'anthropic'").run();
		} finally {
			brokerDb.close();
		}
		const sourceDb = new Database(join(f.source, "agent.db"));
		try {
			sourceDb.query("DELETE FROM auth_credentials WHERE provider = 'anthropic'").run();
		} finally {
			sourceDb.close();
		}

		const warn = spyOn(console, "warn").mockImplementation(() => {});
		try {
			const result = await provision(f, "update");
			expect(result.status).toBe("ok");
			const line = warn.mock.calls
				.map((call) => String(call[0]))
				.find((value) => value.startsWith("broker_agent_skipped_credentials"));
			expect(line).toBeDefined();
			expect(line).toContain("providers=anthropic");
			expect(line).toContain("gjc auth-broker login <provider>");
		} finally {
			warn.mockRestore();
		}
		expect(credentialRows(join(f.agentDir, "agent.db"))).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);
		const manifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
			filteredProviders?: string[];
			filteredProvidersNotified?: boolean;
		};
		expect(manifest.filteredProviders).toEqual(["anthropic"]);
		expect(manifest.filteredProvidersNotified).toBe(true);
	});

	test("update replacing the manifest preserves a recovered pending credential notice", async () => {
		const f = await fixture();
		const sourceDb = new Database(join(f.source, "agent.db"));
		sourceDb.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)").run("anthropic", "anthropic-token");
		sourceDb.close();
		await provision(f, "force");
		const manifestPath = homeLayout(f.home).brokerProvisionManifest;
		const first = JSON.parse(await readFile(manifestPath, "utf8")) as {
			genId: string;
			filteredProviders?: string[];
			filteredProvidersNotified?: boolean;
		};
		expect(first.filteredProviders).toEqual(["anthropic"]);
		expect(first.filteredProvidersNotified).toBe(true);
		// Simulate an unacknowledged notice that recovery observes before this update replaces
		// the manifest after a non-database allowlisted file changes.
		await writeFile(manifestPath, `${JSON.stringify({ ...first, filteredProvidersNotified: false }, null, 2)}\n`, {
			mode: 0o600,
		});
		await writeFile(join(f.source, "models.yml"), "model: replacement\n");

		const warn = spyOn(console, "warn").mockImplementation(() => {});
		try {
			const result = await provision(f, "update");
			expect(result.status).toBe("ok");
			expect(result.genId).not.toBe(first.genId);
			const line = warn.mock.calls
				.map((call) => String(call[0]))
				.find((value) => value.startsWith("broker_agent_skipped_credentials"));
			expect(line).toBeDefined();
			expect(line).toContain("providers=anthropic");
			const replacement = JSON.parse(await readFile(manifestPath, "utf8")) as {
				genId: string;
				filteredProviders?: string[];
				filteredProvidersNotified?: boolean;
			};
			expect(replacement.genId).not.toBe(first.genId);
			expect(replacement.filteredProviders).toEqual(["anthropic"]);
			expect(replacement.filteredProvidersNotified).toBe(true);
			const next = await provision(f, "update");
			expect(next.status).toBe("nothing_to_do");
		} finally {
			warn.mockRestore();
		}
	});

	test("update migrates an unchanged legacy source/copy pair", async () => {
		const f = await fixture();
		await seedLegacyProvision(f);
		const before = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(before.entries.find((entry) => entry.name === "agent.db")?.state).toBe("in_sync");

		const result = await provision(f, "update");
		expect(result.status).toBe("ok");
		expect(credentialRows(join(f.agentDir, "agent.db"))).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);
		const manifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
			version: number;
		};
		expect(manifest.version).toBe(3);
	});

	test("legacy v2 manifest source-only credential change is recognized and resynchronized by update", async () => {
		const f = await fixture();
		await seedLegacyProvision(f);
		const sourceDb = new Database(join(f.source, "agent.db"));
		try {
			sourceDb
				.query(
					"UPDATE auth_credentials SET data = 'operator-github-key-v2' WHERE provider = 'github' AND credential_type = 'api_key'",
				)
				.run();
		} finally {
			sourceDb.close();
		}

		const before = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(before.entries.find((entry) => entry.name === "agent.db")?.state).toBe("source_changed");

		const result = await provision(f, "update");
		expect(result.status).toBe("ok");
		expect(credentialRows(join(f.agentDir, "agent.db"))).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key-v2" },
		]);
		const manifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
			version: number;
		};
		expect(manifest.version).toBe(3);
		const after = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(after.entries.find((entry) => entry.name === "agent.db")?.state).toBe("in_sync");
	});

	test("force re-provision keeps broker-side anthropic row", async () => {
		const f = await fixture();
		// Create a source agent.db with only non-rotating credential
		const sourceDb = new Database(join(f.source, "agent.db"));
		sourceDb.query("DELETE FROM auth_credentials").run();
		sourceDb.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)").run("github", "github-token");
		sourceDb.close();

		const lease = await acquireLease(f.home, "broker");
		try {
			// First provision
			await provisionBrokerAgent({
				home: f.home,
				agentDir: f.agentDir,
				source: f.source,
				mode: "force",
				lease,
			});

			// Manually add anthropic credential to broker agent.db (broker logs in separately)
			const brokerDb = new Database(join(f.agentDir, "agent.db"));
			brokerDb
				.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)")
				.run("anthropic", "broker-anthropic-token");
			brokerDb.close();

			// Force re-provision
			await provisionBrokerAgent({
				home: f.home,
				agentDir: f.agentDir,
				source: f.source,
				mode: "force",
				lease,
			});

			// Verify broker's anthropic row is still there
			const brokerDb2 = new Database(join(f.agentDir, "agent.db"), { readonly: true });
			try {
				const anthropic = brokerDb2.query("SELECT token FROM auth_credentials WHERE provider = 'anthropic'").get() as
					| { token: unknown }
					| undefined;
				expect(anthropic?.token).toBe("broker-anthropic-token");
			} finally {
				brokerDb2.close();
			}
		} finally {
			await lease.release();
		}
	});

	test("legacy v2 migration discards a broker-refreshed GitLab Duo credential instead of restoring the revoked source copy", async () => {
		const f = await fixture();
		await seedLegacyProvision(f, { oauthProvider: "gitlab-duo", oauthToken: "operator-gitlab-duo-oauth" });
		// The broker refreshed its copied GitLab Duo token; the idle operator source still holds the revoked original.
		const brokerDb = new Database(join(f.agentDir, "agent.db"));
		try {
			brokerDb
				.query("UPDATE auth_credentials SET data = 'broker-refreshed-gitlab-duo-oauth' WHERE provider = 'gitlab-duo'")
				.run();
		} finally {
			brokerDb.close();
		}

		const result = await provision(f, "update");
		expect(result.status).toBe("ok");
		expect(credentialRows(join(f.agentDir, "agent.db"))).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);
		expect(credentialRows(join(f.source, "agent.db"))).toContainEqual({
			provider: "gitlab-duo",
			credential_type: "oauth",
			data: "operator-gitlab-duo-oauth",
		});
		const manifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
			version: number;
		};
		expect(manifest.version).toBe(3);
		const drift = await brokerAgentDrift({ home: f.home, agentDir: f.agentDir, source: f.source });
		expect(drift.entries.find((entry) => entry.name === "agent.db")?.state).toBe("in_sync");
	});

	test.each([
		["GJC 0.23", UPSTREAM_CANONICAL_TRIGGER_DDL, CANONICAL_TRIGGER_STORED_SQL],
		[
			"GJC 0.24",
			UPSTREAM_CANONICAL_TRIGGER_DDL.replaceAll("\n", "\n\t"),
			CANONICAL_TRIGGER_STORED_SQL.replaceAll("\n", "\n\t"),
		],
	])("canonical %s trigger is preserved and remains functional across re-provisioning", async (_release, ddl, storedSql) => {
		const f = await fixture();
		const sourcePath = join(f.source, "agent.db");
		const sourceDb = new Database(sourcePath);
		try {
			installGjcAuthSchema(sourceDb, {
				triggers: [ddl],
				credentials: [
					{ id: 1, provider: "github", credentialType: "api_key", data: "operator-github-key" },
					{
						id: 2,
						provider: "anthropic",
						credentialType: "oauth",
						data: '{"access":"operator-access","refresh":"operator-refresh","expires":1}',
					},
				],
			});
		} finally {
			sourceDb.close();
		}
		const sourceDigest = await fileDigest(sourcePath);

		await expect(provision(f, "force")).resolves.toMatchObject({ status: "ok" });
		const brokerPath = join(f.agentDir, "agent.db");
		expect(credentialRows(brokerPath)).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);
		expect(credentialRows(sourcePath)).toContainEqual({
			provider: "anthropic",
			credential_type: "oauth",
			data: '{"access":"operator-access","refresh":"operator-refresh","expires":1}',
		});
		expect(await fileDigest(sourcePath)).toBe(sourceDigest);
		expect(credentialTriggers(brokerPath)).toEqual([
			{ name: "retire_oauth_rejected_refresh_attempt_on_complete", sql: storedSql },
		]);

		// Simulate a broker-owned login, then re-provision so the broker row is merged into a fresh copy.
		const brokerDb = new Database(brokerPath);
		try {
			brokerDb
				.query("INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (?, ?, ?, ?)")
				.run(3, "openai-codex", "oauth", '{"access":"broker-access","refresh":"broker-refresh","expires":10}');
		} finally {
			brokerDb.close();
		}
		await expect(provision(f, "force")).resolves.toMatchObject({ status: "ok" });
		expect(credentialRows(brokerPath)).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
			{
				provider: "openai-codex",
				credential_type: "oauth",
				data: '{"access":"broker-access","refresh":"broker-refresh","expires":10}',
			},
		]);
		expect(credentialTriggers(brokerPath)).toEqual([
			{ name: "retire_oauth_rejected_refresh_attempt_on_complete", sql: storedSql },
		]);

		const exercised = new Database(brokerPath);
		try {
			const brokerRow = exercised.query("SELECT id FROM auth_credentials WHERE provider = 'openai-codex'").get() as {
				id: number;
			};
			exercised
				.query("INSERT INTO oauth_refresh_leases (credential_id, token_fingerprint) VALUES (?, ?)")
				.run(brokerRow.id, "match-fp");
			exercised
				.query(
					"INSERT INTO oauth_rejected_refresh_attempts (credential_id, token_fingerprint) VALUES (?, ?), (?, ?), (?, ?)",
				)
				.run(brokerRow.id, "match-fp", brokerRow.id, "other-fp", brokerRow.id + 100, "match-fp");
			exercised
				.query("UPDATE auth_credentials SET data = ? WHERE id = ?")
				.run('{"access":"broker-access-refreshed","refresh":"broker-refresh","expires":20}', brokerRow.id);
			expect(
				exercised
					.query(
						"SELECT credential_id, token_fingerprint FROM oauth_rejected_refresh_attempts ORDER BY credential_id, token_fingerprint",
					)
					.all(),
			).toEqual([
				{ credential_id: brokerRow.id, token_fingerprint: "other-fp" },
				{ credential_id: brokerRow.id + 100, token_fingerprint: "match-fp" },
			]);
		} finally {
			exercised.close();
		}
		expect(await fileDigest(sourcePath)).toBe(sourceDigest);
	});

	test("provisioning rejects a same-name altered canonical trigger definition", async () => {
		const f = await fixture();
		const sourcePath = join(f.source, "agent.db");
		const alteredTrigger = UPSTREAM_CANONICAL_TRIGGER_DDL.replace(
			"NEW.credential_type = 'oauth'",
			"NEW.credential_type = 'api_key'",
		);
		expect(alteredTrigger).not.toBe(UPSTREAM_CANONICAL_TRIGGER_DDL);
		const sourceDb = new Database(sourcePath);
		try {
			installGjcAuthSchema(sourceDb, {
				triggers: [alteredTrigger],
				credentials: [
					{ id: 1, provider: "github", credentialType: "api_key", data: "operator-github-key" },
					{ id: 2, provider: "anthropic", credentialType: "oauth", data: "operator-anthropic-oauth" },
				],
			});
		} finally {
			sourceDb.close();
		}
		const sourceDigest = await fileDigest(sourcePath);

		const failure = await provisionFailure(provision(f, "force"));
		expect(failure.code).toBe("broker_agent_failed_restored");
		expect(failure.message).toContain("verified canonical definition");
		expect(await Bun.file(homeLayout(f.home).brokerProvisionManifest).exists()).toBe(false);
		expect(await Bun.file(join(f.agentDir, "agent.db")).exists()).toBe(false);
		expect(await fileDigest(sourcePath)).toBe(sourceDigest);
		expect(credentialRows(sourcePath)).toContainEqual({
			provider: "anthropic",
			credential_type: "oauth",
			data: "operator-anthropic-oauth",
		});
		const leftovers = (await readdir(homeLayout(f.home).brokerProvisionDir)).filter(
			(name) => name.startsWith("gen-") || name.startsWith("prev-") || name === "journal.json",
		);
		expect(leftovers).toEqual([]);
	});

	test("trigger validation rejects a same-name altered definition before any DELETE in the copy", async () => {
		const f = await fixture();
		const sourcePath = join(f.source, "agent.db");
		const sourceDb = new Database(sourcePath);
		try {
			installGjcAuthSchema(sourceDb, {
				triggers: [
					"CREATE TRIGGER retire_oauth_rejected_refresh_attempt_on_complete BEFORE DELETE ON auth_credentials BEGIN SELECT RAISE(ABORT, 'delete-attempted'); END;",
				],
				credentials: [
					{ id: 1, provider: "github", credentialType: "api_key", data: "operator-github-key" },
					{ id: 2, provider: "anthropic", credentialType: "oauth", data: "operator-anthropic-oauth" },
				],
			});
		} finally {
			sourceDb.close();
		}
		const sourceDigest = await fileDigest(sourcePath);
		const destination = join(f.root, "staged-copy.db");

		let message = "";
		try {
			snapshotAgentDbWithoutRotatingCredentials(sourcePath, destination);
		} catch (error) {
			message = error instanceof Error ? error.message : String(error);
		}
		expect(message).toContain("verified canonical definition");
		expect(message).not.toContain("delete-attempted");
		expect(credentialRows(destination)).toContainEqual({
			provider: "anthropic",
			credential_type: "oauth",
			data: "operator-anthropic-oauth",
		});
		expect(await fileDigest(sourcePath)).toBe(sourceDigest);
	});

	test("provisioning rejects canonical plus unexpected auth_credentials triggers", async () => {
		const f = await fixture();
		const sourcePath = join(f.source, "agent.db");
		const sourceDb = new Database(sourcePath);
		try {
			installGjcAuthSchema(sourceDb, {
				triggers: [
					UPSTREAM_CANONICAL_TRIGGER_DDL,
					"CREATE TRIGGER unexpected_auth_trigger AFTER DELETE ON auth_credentials BEGIN SELECT 1; END;",
				],
				credentials: [
					{ id: 1, provider: "github", credentialType: "api_key", data: "operator-github-key" },
					{ id: 2, provider: "anthropic", credentialType: "oauth", data: "operator-anthropic-oauth" },
				],
			});
		} finally {
			sourceDb.close();
		}
		const sourceDigest = await fileDigest(sourcePath);

		const failure = await provisionFailure(provision(f, "force"));
		expect(failure.code).toBe("broker_agent_failed_restored");
		expect(failure.message).toContain("verified canonical definition");
		expect(await Bun.file(homeLayout(f.home).brokerProvisionManifest).exists()).toBe(false);
		expect(await Bun.file(join(f.agentDir, "agent.db")).exists()).toBe(false);
		expect(await fileDigest(sourcePath)).toBe(sourceDigest);
	});

	test("no-rotating-row source with canonical plus unexpected trigger fails before broker merge and preserves prior broker", async () => {
		const f = await fixture();
		const sourcePath = join(f.source, "agent.db");
		const seedSource = new Database(sourcePath);
		try {
			installGjcAuthSchema(seedSource, {
				triggers: [UPSTREAM_CANONICAL_TRIGGER_DDL],
				credentials: [{ id: 1, provider: "github", credentialType: "api_key", data: "operator-github-key" }],
			});
		} finally {
			seedSource.close();
		}
		await expect(provision(f, "force")).resolves.toMatchObject({ status: "ok" });
		const brokerPath = join(f.agentDir, "agent.db");
		const manifestPath = homeLayout(f.home).brokerProvisionManifest;
		expect(credentialRows(brokerPath)).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);
		expect(credentialTriggers(brokerPath)).toEqual([
			{ name: "retire_oauth_rejected_refresh_attempt_on_complete", sql: CANONICAL_TRIGGER_STORED_SQL },
		]);

		const brokerDb = new Database(brokerPath);
		try {
			brokerDb
				.query("INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (?, ?, ?, ?)")
				.run(10, "openai-codex", "oauth", "broker-openai-oauth");
		} finally {
			brokerDb.close();
		}
		const brokerDigest = await fileDigest(brokerPath);
		const manifestBytes = await readFile(manifestPath, "utf8");

		const sourceDb = new Database(sourcePath);
		try {
			sourceDb.exec(
				"CREATE TRIGGER reject_merge_insert BEFORE INSERT ON auth_credentials BEGIN SELECT RAISE(ABORT, 'unexpected merge insert'); END;",
			);
		} finally {
			sourceDb.close();
		}
		expect(credentialRows(sourcePath)).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);
		const sourceDigest = await fileDigest(sourcePath);

		const failure = await provisionFailure(provision(f, "force"));
		expect(failure.code).toBe("broker_agent_failed_restored");
		expect(failure.message).toContain("verified canonical definition");
		expect(failure.message).not.toContain("unexpected merge insert");
		expect(await fileDigest(brokerPath)).toBe(brokerDigest);
		expect(await readFile(manifestPath, "utf8")).toBe(manifestBytes);
		expect(credentialRows(brokerPath)).toContainEqual({
			provider: "openai-codex",
			credential_type: "oauth",
			data: "broker-openai-oauth",
		});
		expect(await fileDigest(sourcePath)).toBe(sourceDigest);
		const leftovers = (await readdir(homeLayout(f.home).brokerProvisionDir)).filter(
			(name) => name.startsWith("gen-") || name.startsWith("prev-") || name === "journal.json",
		);
		expect(leftovers).toEqual([]);
	});

	test("provisioning fails closed when a source trigger suppresses rotating OAuth deletion", async () => {
		const f = await fixture();
		const sourceDb = new Database(join(f.source, "agent.db"));
		try {
			sourceDb.exec(`
				DROP TABLE auth_credentials;
				CREATE TABLE auth_credentials (id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL, credential_type TEXT NOT NULL, data TEXT NOT NULL, identity_key TEXT DEFAULT NULL, revision INTEGER NOT NULL DEFAULT 1);
				CREATE TRIGGER suppress_oauth_delete BEFORE DELETE ON auth_credentials
				WHEN OLD.provider = 'anthropic' AND OLD.credential_type = 'oauth'
				BEGIN SELECT RAISE(IGNORE); END;
				INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (1, 'github', 'api_key', 'operator-github-key');
				INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (2, 'anthropic', 'oauth', 'operator-anthropic-oauth');
			`);
		} finally {
			sourceDb.close();
		}

		await expect(provision(f, "force")).rejects.toMatchObject({ code: "broker_agent_failed_restored" });
		expect(await Bun.file(homeLayout(f.home).brokerProvisionManifest).exists()).toBe(false);
		expect(await Bun.file(join(f.agentDir, "agent.db")).exists()).toBe(false);
		expect(credentialRows(join(f.source, "agent.db"))).toContainEqual({
			provider: "anthropic",
			credential_type: "oauth",
			data: "operator-anthropic-oauth",
		});
	});

	test.each([
		"rotated",
		"deleted",
	] as const)("v3 manifest for another target does not preserve rotating OAuth rows after source credential %s", async (change) => {
		const f = await fixture();
		const sourceDb = new Database(join(f.source, "agent.db"));
		try {
			sourceDb.exec(`
					DROP TABLE auth_credentials;
					CREATE TABLE auth_credentials (id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL, credential_type TEXT NOT NULL, data TEXT NOT NULL, identity_key TEXT DEFAULT NULL, revision INTEGER NOT NULL DEFAULT 1);
					INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (1, 'github', 'api_key', 'operator-github-key');
					INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (2, 'anthropic', 'oauth', 'operator-anthropic-oauth');
				`);
		} finally {
			sourceDb.close();
		}
		await provision(f, "force");
		const targetB = join(f.root, "broker-target-b");
		await mkdir(targetB, { recursive: true, mode: 0o700 });
		const legacyDb = new Database(join(targetB, "agent.db"));
		try {
			legacyDb.exec(`
					CREATE TABLE auth_credentials (id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL, credential_type TEXT NOT NULL, data TEXT NOT NULL, identity_key TEXT DEFAULT NULL, revision INTEGER NOT NULL DEFAULT 1);
					INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (1, 'github', 'api_key', 'operator-github-key');
					INSERT INTO auth_credentials (id, provider, credential_type, data) VALUES (2, 'anthropic', 'oauth', 'legacy-stale-copied-oauth');
				`);
		} finally {
			legacyDb.close();
		}
		const changedSourceDb = new Database(join(f.source, "agent.db"));
		try {
			if (change === "rotated") {
				changedSourceDb
					.query("UPDATE auth_credentials SET data = 'operator-anthropic-oauth-rotated' WHERE provider = 'anthropic'")
					.run();
			} else {
				changedSourceDb.query("DELETE FROM auth_credentials WHERE provider = 'anthropic'").run();
			}
		} finally {
			changedSourceDb.close();
		}

		const lease = await acquireLease(f.home, "broker");
		try {
			const result = await provisionBrokerAgent({
				home: f.home,
				agentDir: targetB,
				source: f.source,
				mode: "force",
				lease,
			});
			expect(result.status).toBe("ok");
		} finally {
			await lease.release();
		}
		expect(credentialRows(join(targetB, "agent.db"))).toEqual([
			{ provider: "github", credential_type: "api_key", data: "operator-github-key" },
		]);
		const manifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
			version: number;
			agentDir: string;
		};
		expect(manifest.version).toBe(3);
		expect(manifest.agentDir).toBe(await realpath(targetB));
		const drift = await brokerAgentDrift({ home: f.home, agentDir: targetB, source: f.source });
		expect(drift.entries.find((entry) => entry.name === "agent.db")?.state).toBe("in_sync");
	});

	test("filtering warning points to the GJC login command and broker agent directory override", async () => {
		const f = await fixture();
		const sourceDb = new Database(join(f.source, "agent.db"));
		try {
			sourceDb.query("DELETE FROM auth_credentials").run();
			sourceDb
				.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)")
				.run("anthropic", "anthropic-token");
		} finally {
			sourceDb.close();
		}
		const warn = spyOn(console, "warn").mockImplementation(() => {});
		try {
			await provision(f, "force");
			const line = warn.mock.calls
				.map((call) => String(call[0]))
				.find((value) => value.startsWith("broker_agent_skipped_credentials"));
			expect(line).toBeDefined();
			expect(line).toContain("gjc auth-broker login <provider>");
			expect(line).toContain(`GJC_CODING_AGENT_DIR='${f.agentDir}'`);
			expect(line).not.toContain("not yet supported");
		} finally {
			warn.mockRestore();
		}
		const manifest = JSON.parse(await readFile(homeLayout(f.home).brokerProvisionManifest, "utf8")) as {
			filteredProviders?: string[];
			filteredProvidersNotified?: boolean;
		};
		expect(manifest.filteredProviders).toEqual(["anthropic"]);
		expect(manifest.filteredProvidersNotified).toBe(true);
	});
	test("recovery replays a persisted credential notice after a crash at manifest commit", async () => {
		const f = await fixture();
		const sourceDb = new Database(join(f.source, "agent.db"));
		try {
			sourceDb
				.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)")
				.run("anthropic", "anthropic-token");
		} finally {
			sourceDb.close();
		}
		const child = await runProvisionCrash(f, join(f.root, "after-manifest.marker"), "after_manifest");
		child.kill("SIGKILL");
		await child.exited;
		expect(child.signalCode).toBe("SIGKILL");
		const layout = homeLayout(f.home);
		const journalPath = join(layout.brokerProvisionDir, "journal.json");
		expect(await Bun.file(journalPath).exists()).toBe(true);
		const before = JSON.parse(await readFile(layout.brokerProvisionManifest, "utf8")) as {
			filteredProviders?: string[];
			filteredProvidersNotified?: boolean;
		};
		expect(before.filteredProviders).toEqual(["anthropic"]);
		expect(before.filteredProvidersNotified).toBe(false);
		const warn = spyOn(console, "warn").mockImplementation(() => {});
		const lease = await acquireLease(f.home, "broker");
		try {
			expect(await recoverProvision(f.home, f.agentDir, lease)).toBe("finished");
			const line = warn.mock.calls
				.map((call) => String(call[0]))
				.find((value) => value.startsWith("broker_agent_skipped_credentials"));
			expect(line).toBeDefined();
			expect(line).toContain("providers=anthropic");
			expect(line).toContain(`GJC_CODING_AGENT_DIR='${f.agentDir}'`);
			const after = JSON.parse(await readFile(layout.brokerProvisionManifest, "utf8")) as {
				filteredProvidersNotified?: boolean;
			};
			expect(after.filteredProvidersNotified).toBe(true);
			const calls = warn.mock.calls.length;
			expect(await recoverProvision(f.home, f.agentDir, lease)).toBe("none");
			expect(warn.mock.calls.length).toBe(calls);
		} finally {
			warn.mockRestore();
			await lease.release();
		}
	});
	test("recovery replays a persisted credential notice when the journal was already finished", async () => {
		const f = await fixture();
		const sourceDb = new Database(join(f.source, "agent.db"));
		try {
			sourceDb
				.query("INSERT INTO auth_credentials (provider, token) VALUES (?, ?)")
				.run("anthropic", "anthropic-token");
		} finally {
			sourceDb.close();
		}
		const child = await runProvisionCrash(f, join(f.root, "finished-journal.marker"), "after_manifest");
		child.kill("SIGKILL");
		await child.exited;
		expect(child.signalCode).toBe("SIGKILL");
		const layout = homeLayout(f.home);
		await rm(join(layout.brokerProvisionDir, "journal.json"));
		const warn = spyOn(console, "warn").mockImplementation(() => {});
		const lease = await acquireLease(f.home, "broker");
		try {
			expect(await recoverProvision(f.home, f.agentDir, lease)).toBe("none");
			const line = warn.mock.calls
				.map((call) => String(call[0]))
				.find((value) => value.startsWith("broker_agent_skipped_credentials"));
			expect(line).toBeDefined();
			expect(line).toContain("providers=anthropic");
			expect(line).toContain("gjc auth-broker login <provider>");
			const after = JSON.parse(await readFile(layout.brokerProvisionManifest, "utf8")) as {
				filteredProvidersNotified?: boolean;
			};
			expect(after.filteredProvidersNotified).toBe(true);
		} finally {
			warn.mockRestore();
			await lease.release();
		}
	});
});
