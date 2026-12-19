import { randomUUID } from "node:crypto";
import type { Stats } from "node:fs";
import {
	chmod,
	copyFile,
	lstat,
	mkdir,
	mkdtemp,
	open,
	readdir,
	readFile,
	realpath,
	rename,
	rm,
	writeFile,
} from "node:fs/promises";
import { basename, dirname, isAbsolute, join, resolve, sep } from "node:path";
import type { Lease } from "@gajae-gateway/home";
import { formatBrokerCredentialWarning, homeLayout, uniqueCredentialProviders } from "@gajae-gateway/home";
import { defaultPidAlive } from "../orchestrator/broker";
import { judgeBrokerLiveness } from "../orchestrator/broker-liveness";
import {
	assertAgentDb,
	assertNoSharedRotatingOAuthCredentials,
	credentialFingerprintFiltered,
	mergeRotatingOAuthCredentials,
	recoverAgentDbJournal,
	snapshotAgentDbWithoutRotatingCredentials,
} from "./agent-db";
import {
	BROKER_AGENT_ALLOWLIST,
	type BrokerAgentAllowlistEntry,
	brokerAgentEntryExists,
	brokerAgentEntryPath,
	fingerprintBrokerAgentEntry,
	hasLiveBrokerUrl,
	resolveBrokerAgentDataSource,
	resolveBrokerAgentSource,
	sourceEntryRootSync,
	sourceEntryStat,
} from "./allowlist";
import { type BrokerAgentEntryState, brokerAgentDrift } from "./drift";

export type BrokerAgentErrorCode =
	| "broker_agent_unprovisioned"
	| "broker_agent_unrecoverable"
	| "broker_agent_invalid_target"
	| "broker_agent_live_link"
	| "broker_still_running"
	| "agent_source_missing"
	| "agent_source_live_link"
	| "broker_agent_symlink"
	| "broker_agent_invalid_entry"
	| "broker_agent_failed_restored"
	| "broker_lease_required";

export class BrokerAgentError extends Error {
	constructor(
		readonly code: BrokerAgentErrorCode,
		message: string,
	) {
		super(`${code}${message ? ` ${message}` : ""}`);
		this.name = "BrokerAgentError";
	}
}

export type BrokerAgentProvisionMode = "force" | "update";
export type BrokerProvisionFault =
	| "after_staging"
	| "after_journal"
	| `after_old_${string}`
	| `after_new_${string}`
	| "before_manifest"
	| "after_manifest";

export interface ProvisionBrokerAgentOptions {
	readonly home: string;
	readonly agentDir: string;
	readonly source: string;
	/** Explicit agent.db source root, used when a manifest records a dataSource differing from source. */
	readonly dataSource?: string;
	readonly mode: BrokerAgentProvisionMode;
	readonly lease: Lease;
	/** Fault seam used by process-crash tests; production callers leave this unset. */
	readonly fault?: (point: BrokerProvisionFault) => void | Promise<void>;
	/** Optional callback to report filtered rotating OAuth providers. */
	readonly onFilteredCredentials?: (providers: readonly string[]) => void;
}

export interface BrokerAgentProvisionResult {
	readonly status: "ok" | "nothing_to_do";
	readonly genId?: string;
	readonly entries: readonly {
		readonly name: BrokerAgentAllowlistEntry["name"];
		readonly kind: string;
		readonly state: BrokerAgentEntryState;
	}[];
}

interface FileIdentity {
	readonly dev: number;
	readonly ino: number;
	readonly size: number;
}
interface JournalEntry {
	readonly original: Record<string, FileIdentity | null>;
	readonly stagedIdentity?: FileIdentity;
}
interface ProvisionJournal {
	readonly version: 1;
	readonly genId: string;
	readonly phase: "swap";
	readonly selected: readonly string[];
	readonly stagedDir: string;
	readonly prevDir: string;
	readonly entries: Record<string, JournalEntry>;
}
interface ManifestEntry {
	readonly sourceFingerprint: string;
	readonly copyFingerprint: string;
	readonly sourceStat: { readonly size: number; readonly mtimeNs: string };
	readonly copiedAt: string;
}
interface BrokerAgentManifest {
	readonly version: 2 | 3;
	readonly genId: string;
	readonly source: string;
	readonly dataSource: string;
	readonly agentDir: string;
	readonly provisionedAt: string;
	readonly by: string;
	readonly entries: Record<string, ManifestEntry>;
	readonly filteredProviders?: readonly string[];
	readonly filteredProvidersNotified?: boolean;
}

const DB_FILES = ["agent.db", "agent.db-wal", "agent.db-shm", "agent.db-journal"] as const;
// Journals written before agent.db-journal was managed record only these three components.
const LEGACY_DB_FILES = ["agent.db", "agent.db-wal", "agent.db-shm"] as const;
const DIRECTORY_MODE = 0o700;
const FILE_MODE = 0o600;

export async function provisionBrokerAgent(options: ProvisionBrokerAgentOptions): Promise<BrokerAgentProvisionResult> {
	assertBrokerLease(options.lease);
	const home = resolve(options.home);
	const agentDir = resolve(options.agentDir);
	if (!isAbsolute(options.agentDir))
		throw new BrokerAgentError("broker_agent_invalid_target", "agentDir must be absolute");
	const source = resolveBrokerAgentSource(options.source);
	const sourceReal = await realpath(source).catch(() => {
		throw new BrokerAgentError("agent_source_missing", `source=${source}`);
	});
	const homeReal = await realpath(home);
	const targetReal = await realpath(agentDir).catch(() => agentDir);
	const dataSource =
		options.dataSource === undefined ? resolveBrokerAgentDataSource(source) : resolve(options.dataSource);
	const dataSourceReal = await realpath(dataSource).catch(() => sourceReal);
	if (
		pathsOverlap(sourceReal, targetReal) ||
		pathsOverlap(sourceReal, homeReal) ||
		pathsOverlap(dataSourceReal, targetReal) ||
		pathsOverlap(dataSourceReal, homeReal)
	)
		throw new BrokerAgentError("agent_source_live_link", "source overlaps broker home or agent directory");
	const sourceConfig = join(source, "config.yml");
	try {
		if (hasLiveBrokerUrl(await readFile(sourceConfig, "utf8")))
			throw new BrokerAgentError("agent_source_live_link", "config.yml sets a live broker URL");
	} catch (error) {
		if (error instanceof BrokerAgentError) throw error;
		if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
	}
	const sourcePresence = new Map<string, boolean>();
	for (const entry of BROKER_AGENT_ALLOWLIST) {
		const root = sourceEntryRootSync(entry, source, dataSource);
		let present: boolean;
		try {
			present = await brokerAgentEntryExists(entry, root);
		} catch (error) {
			throw brokerAgentEntryRefusal(error);
		}
		sourcePresence.set(entry.name, present);
		if (entry.required && !present) throw new BrokerAgentError("agent_source_missing", `entry=${entry.name}`);
	}
	const agentDbEntry = BROKER_AGENT_ALLOWLIST[0];
	const sourceAgentDbPath = brokerAgentEntryPath(agentDbEntry, sourceEntryRootSync(agentDbEntry, source, dataSource));
	const layout = homeLayout(home);
	await assertNoSymlinkAncestors(agentDir);
	await assertNoSymlinkAncestors(layout.brokerProvisionDir);
	if (targetReal !== agentDir)
		throw new BrokerAgentError("broker_agent_invalid_target", "agentDir resolves through a symlink");
	if (await pathExists(agentDir)) await assertAgentDirectory(agentDir);
	else await ensureAgentDirectory(agentDir);
	await assertAgentDirectory(agentDir);
	await validateTargetEntries(agentDir);
	await ensureProvisionDirectory(home);
	const live = await judgeBrokerLiveness(join(agentDir, "sdk", "broker.json"), defaultPidAlive);
	if (live.state === "live") throw new BrokerAgentError("broker_still_running", `pid=${live.pid}`);
	const recovery = await recoverProvisionInternal(home, agentDir, options.lease);
	const recoveredPendingProviders = pendingFilteredProviders(recovery.manifest);
	const previousManifest = await readManifest(layout.brokerProvisionManifest);
	// Only a valid version 3 manifest for this exact canonical target proves the existing broker
	// database was provisioned with rotating OAuth rows filtered. A version 2 manifest, an absent
	// manifest, or a manifest naming another target leaves existing rotating rows ambiguous, so
	// discard them instead of blessing them with v3 provenance.
	const preserveBrokerOwnedRows =
		previousManifest?.version === 3 &&
		typeof previousManifest.agentDir === "string" &&
		isAbsolute(previousManifest.agentDir) &&
		resolve(previousManifest.agentDir) === targetReal;
	const legacyCredentials = !preserveBrokerOwnedRows;

	const drift = await brokerAgentDrift({ home, agentDir, source, dataSource });
	const selected = BROKER_AGENT_ALLOWLIST.filter((entry) => {
		if (!sourcePresence.get(entry.name)) return false;
		if (options.mode === "force") return true;
		// Legacy or missing-provenance manifests may describe a broker database containing legacy
		// operator copies, so always re-stage agent.db to migrate them.
		if (legacyCredentials && entry.name === "agent.db") return true;
		const state = drift.entries.find((item) => item.name === entry.name)?.state;
		return state === "source_changed" || state === "missing_copy";
	});
	const selectedNames = new Set(selected.map((entry) => entry.name));
	const resultEntries: BrokerAgentProvisionResult["entries"] = BROKER_AGENT_ALLOWLIST.map((entry) => ({
		name: entry.name,
		kind: entry.kind,
		state: selectedNames.has(entry.name)
			? "in_sync"
			: (drift.entries.find((item) => item.name === entry.name)?.state ?? "absent"),
	}));
	if (selected.length === 0) {
		if (recoveredPendingProviders.length > 0) {
			emitFilteredCredentials(recoveredPendingProviders, resolve(agentDir));
			await acknowledgeFilteredProviders(layout.brokerProvisionManifest, recovery.manifest);
		}
		console.info(`broker_agent_sync copied=0 kept=${resultEntries.length} exit=0`);
		return { status: "nothing_to_do", entries: resultEntries };
	}

	const stagedDir = await mkdtemp(join(layout.brokerProvisionDir, "gen-"));
	const genId = basename(stagedDir).slice("gen-".length);
	const prevDir = join(layout.brokerProvisionDir, `prev-${genId}`);
	const stagedMetadata = new Map<
		string,
		{ sourceFingerprint: string; copyFingerprint: string; sourceStat: ManifestEntry["sourceStat"] }
	>();
	const filteredCredentials: string[] = [];
	let journalPersisted = false;
	try {
		for (const entry of selected) {
			const sourceRoot = sourceEntryRootSync(entry, source, dataSource);
			const sourcePath = brokerAgentEntryPath(entry, sourceRoot);
			const stagePath = brokerAgentEntryPath(entry, stagedDir);
			const brokerPath = entry.name === "agent.db" ? brokerAgentEntryPath(entry, agentDir) : undefined;
			await stageEntry(
				entry,
				sourcePath,
				stagePath,
				filteredCredentials,
				brokerPath,
				entry.name === "agent.db" && preserveBrokerOwnedRows,
			);
			// For sqlite entries, fingerprint source and copy over the same row set: rotating OAuth rows are
			// never synced (the copy holds the broker's own login), so they must not count as drift.
			const copyFingerprint =
				entry.form === "sqlite"
					? credentialFingerprintFiltered(stagePath, true)
					: await fingerprintBrokerAgentEntry(entry, stagePath);
			const sourceFingerprint =
				entry.form === "sqlite"
					? credentialFingerprintFiltered(sourcePath, true)
					: await fingerprintBrokerAgentEntry(entry, sourcePath);
			const sourceStat = await sourceEntryStat(entry, sourceRoot);
			stagedMetadata.set(entry.name, { sourceFingerprint, copyFingerprint, sourceStat });
		}
		await syncDirectory(stagedDir);
		await options.fault?.("after_staging");

		const journalEntries: Record<string, JournalEntry> = {};
		for (const entry of selected) {
			const original: Record<string, FileIdentity | null> = {};
			for (const name of targetComponents(entry)) original[name] = await identityOrNull(join(agentDir, name));
			const stagedIdentity = await identityOrNull(brokerAgentEntryPath(entry, stagedDir));
			if (!stagedIdentity)
				throw new BrokerAgentError("broker_agent_unrecoverable", `staged entry disappeared: ${entry.name}`);
			journalEntries[entry.name] = { original, stagedIdentity };
		}
		await mkdir(prevDir, { mode: DIRECTORY_MODE });
		await chmod(prevDir, DIRECTORY_MODE);
		const journal: ProvisionJournal = {
			version: 1,
			genId,
			phase: "swap",
			selected: selected.map((entry) => entry.name),
			stagedDir,
			prevDir,
			entries: journalEntries,
		};
		await writeJsonAtomic(layout.brokerProvisionDir, join(layout.brokerProvisionDir, "journal.json"), journal);
		journalPersisted = true;
		await options.fault?.("after_journal");

		for (const entry of selected) {
			for (const name of targetComponents(entry)) {
				if (!journalEntries[entry.name]?.original[name]) continue;
				await rename(join(agentDir, name), join(prevDir, name));
				await syncDirectory(agentDir);
				await syncDirectory(prevDir);
				await options.fault?.(`after_old_${name}`);
			}
			await rename(brokerAgentEntryPath(entry, stagedDir), brokerAgentEntryPath(entry, agentDir));
			await syncDirectory(stagedDir);
			await syncDirectory(agentDir);
			await options.fault?.(`after_new_${entry.name}`);
		}
		await assertAgentDb(join(agentDir, "agent.db"));
		assertNoSharedRotatingOAuthCredentials(join(agentDir, "agent.db"), sourceAgentDbPath);
		await options.fault?.("before_manifest");

		const previous = await readManifest(layout.brokerProvisionManifest);
		const entries: Record<string, ManifestEntry> = { ...(previous?.entries ?? {}) };
		for (const entry of selected) {
			const metadata = stagedMetadata.get(entry.name);
			if (!metadata) throw new BrokerAgentError("broker_agent_unrecoverable", `staged metadata missing: ${entry.name}`);
			entries[entry.name] = { ...metadata, copiedAt: new Date().toISOString() };
		}
		const filteredProviders = uniqueCredentialProviders([...recoveredPendingProviders, ...filteredCredentials]);
		const manifest: BrokerAgentManifest = {
			version: 3,
			genId,
			source: sourceReal,
			dataSource: dataSourceReal,
			agentDir: targetReal,
			provisionedAt: new Date().toISOString(),
			by: process.env.USER ?? "gajaeway",
			entries,
			...(filteredProviders.length === 0 ? {} : { filteredProviders, filteredProvidersNotified: false }),
		};
		await writeJsonAtomic(layout.brokerProvisionDir, layout.brokerProvisionManifest, manifest);
		await options.fault?.("after_manifest");
		await finishCommit(layout.brokerProvisionDir, journal);
		warnFilteredCredentials(filteredProviders, options);
		await acknowledgeFilteredProviders(layout.brokerProvisionManifest, manifest);
		logProvisioned(
			genId,
			manifest.by,
			selected.map((entry) => entry.name),
			BROKER_AGENT_ALLOWLIST.length - selected.length,
		);
		return { status: "ok", genId, entries: resultEntries };
	} catch (error) {
		if (!journalPersisted) {
			await rm(stagedDir, { recursive: true, force: true }).catch(() => {});
			await rm(prevDir, { recursive: true, force: true }).catch(() => {});
			throw asBrokerAgentError(error);
		}
		try {
			const recovery = await recoverProvisionInternal(home, agentDir, options.lease);
			const manifest = recovery.manifest;
			if (manifest?.genId === genId || recovery.outcome === "finished") {
				const providers = uniqueCredentialProviders([...pendingFilteredProviders(manifest), ...filteredCredentials]);
				warnFilteredCredentials(providers, options);
				await acknowledgeFilteredProviders(layout.brokerProvisionManifest, manifest);
				logProvisioned(
					genId,
					manifest?.by ?? process.env.USER ?? "gajaeway",
					selected.map((entry) => entry.name),
					BROKER_AGENT_ALLOWLIST.length - selected.length,
				);
				return { status: "ok", genId, entries: resultEntries };
			}
			const pending = pendingFilteredProviders(manifest);
			if (pending.length > 0) {
				emitFilteredCredentials(pending, resolve(agentDir));
				await acknowledgeFilteredProviders(layout.brokerProvisionManifest, manifest);
			}
			throw new BrokerAgentError("broker_agent_failed_restored", errorMessage(error));
		} catch (recoveryError) {
			if (recoveryError instanceof BrokerAgentError && recoveryError.code === "broker_agent_failed_restored")
				throw recoveryError;
			throw new BrokerAgentError(
				"broker_agent_unrecoverable",
				`cause=${errorMessage(error)} recovery=${errorMessage(recoveryError)}`,
			);
		}
	}
}

interface ProvisionRecovery {
	readonly outcome: "none" | "rolled_back" | "finished";
	readonly manifest?: BrokerAgentManifest;
}

export async function recoverProvision(
	home: string,
	agentDir: string,
	lease: Lease,
): Promise<"none" | "rolled_back" | "finished"> {
	const recovery = await recoverProvisionInternal(home, agentDir, lease);
	const pending = pendingFilteredProviders(recovery.manifest);
	if (pending.length > 0) {
		emitFilteredCredentials(pending, resolve(agentDir));
		await acknowledgeFilteredProviders(homeLayout(resolve(home)).brokerProvisionManifest, recovery.manifest);
	}
	return recovery.outcome;
}

async function recoverProvisionInternal(home: string, agentDir: string, lease: Lease): Promise<ProvisionRecovery> {
	assertBrokerLease(lease);
	const layout = homeLayout(resolve(home));
	const journalPath = join(layout.brokerProvisionDir, "journal.json");
	try {
		await assertNoSymlinkAncestors(layout.brokerProvisionDir);
	} catch (error) {
		throw new BrokerAgentError("broker_agent_unrecoverable", `provision path invalid: ${errorMessage(error)}`);
	}
	let journalInfo: Stats;
	try {
		journalInfo = await lstat(journalPath);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") {
			await cleanupOrphanProvisionDirectories(layout.brokerProvisionDir);
			const manifest = await readManifest(layout.brokerProvisionManifest).catch((manifestError) => {
				throw new BrokerAgentError(
					"broker_agent_unrecoverable",
					`manifest read failed: ${errorMessage(manifestError)}`,
				);
			});
			console.info("broker_agent_recovered phase=none");
			return { outcome: "none", manifest };
		}
		throw new BrokerAgentError("broker_agent_unrecoverable", `journal stat failed: ${errorMessage(error)}`);
	}
	if (
		journalInfo.isSymbolicLink() ||
		!journalInfo.isFile() ||
		journalInfo.nlink !== 1 ||
		(journalInfo.mode & 0o777) !== FILE_MODE
	)
		throw new BrokerAgentError("broker_agent_unrecoverable", "journal must be a regular 0600 file with one link");
	let raw: string;
	try {
		raw = await readFile(journalPath, "utf8");
	} catch (error) {
		throw new BrokerAgentError("broker_agent_unrecoverable", `journal read failed: ${errorMessage(error)}`);
	}
	let journal: ProvisionJournal;
	try {
		journal = parseJournal(JSON.parse(raw), layout.brokerProvisionDir);
		await assertProvisionJournalDirectory(journal.stagedDir);
		await assertProvisionJournalDirectory(journal.prevDir);
	} catch (error) {
		throw new BrokerAgentError("broker_agent_unrecoverable", `journal invalid: ${errorMessage(error)}`);
	}
	const manifest = await readManifest(layout.brokerProvisionManifest).catch((error) => {
		throw new BrokerAgentError("broker_agent_unrecoverable", `manifest read failed: ${errorMessage(error)}`);
	});
	if (manifest?.genId === journal.genId) {
		try {
			await assertAgentDb(join(resolve(agentDir), "agent.db"));
			await finishCommit(layout.brokerProvisionDir, journal);
			console.info("broker_agent_recovered phase=finished");
			return { outcome: "finished", manifest };
		} catch (error) {
			throw new BrokerAgentError("broker_agent_unrecoverable", `committed generation invalid: ${errorMessage(error)}`);
		}
	}
	try {
		await rollbackJournal(resolve(agentDir), layout.brokerProvisionDir, journal);
		if (manifest) await assertAgentDb(join(resolve(agentDir), "agent.db"));
		console.info("broker_agent_recovered phase=rolled_back");
		return { outcome: "rolled_back", manifest };
	} catch (error) {
		throw new BrokerAgentError("broker_agent_unrecoverable", `rollback failed: ${errorMessage(error)}`);
	}
}

function logProvisioned(genId: string, by: string, copied: readonly string[], kept: number): void {
	console.info(`broker_agent_provisioned genId=${genId} by=${by} entries=${copied.join(",")}`);
	console.info(`broker_agent_sync copied=${copied.length} kept=${kept} exit=0`);
}

function warnFilteredCredentials(filtered: readonly string[], options: ProvisionBrokerAgentOptions): void {
	const unique = uniqueCredentialProviders(filtered);
	if (unique.length === 0) return;
	emitFilteredCredentials(unique, resolve(options.agentDir));
	options.onFilteredCredentials?.(unique);
}

function emitFilteredCredentials(filtered: readonly string[], agentDir: string): void {
	const warning = formatBrokerCredentialWarning(filtered, agentDir);
	if (warning !== undefined) console.warn(warning);
}

function pendingFilteredProviders(manifest: BrokerAgentManifest | undefined): string[] {
	if (manifest?.version !== 3 || manifest.filteredProvidersNotified === true) return [];
	return uniqueCredentialProviders(manifest.filteredProviders ?? []);
}

async function acknowledgeFilteredProviders(
	manifestPath: string,
	manifest: BrokerAgentManifest | undefined,
): Promise<void> {
	if (manifest?.version !== 3 || manifest.filteredProvidersNotified === true) return;
	if (!manifest.filteredProviders || manifest.filteredProviders.length === 0) return;
	try {
		await writeJsonAtomic(dirname(manifestPath), manifestPath, {
			...manifest,
			filteredProvidersNotified: true,
		});
	} catch {
		// The warning was delivered; a failed acknowledgement only means it may replay later.
	}
}

export async function assertAgentDirectory(agentDir: string): Promise<void> {
	let info: Stats;
	try {
		info = await lstat(agentDir);
	} catch (error) {
		throw new BrokerAgentError(
			"broker_agent_invalid_target",
			`agentDir unavailable: ${(error as NodeJS.ErrnoException).code ?? "unknown"}`,
		);
	}
	if (info.isSymbolicLink() || !info.isDirectory() || (info.mode & 0o777) !== DIRECTORY_MODE)
		throw new BrokerAgentError("broker_agent_invalid_target", "agentDir must be a real directory with mode 0700");
	const canonical = await realpath(agentDir);
	if (canonical !== resolve(agentDir))
		throw new BrokerAgentError("broker_agent_invalid_target", "agentDir resolves through a symlink");
}

export function assertBrokerLease(lease: Lease): void {
	if (
		!lease ||
		typeof lease !== "object" ||
		lease.name !== "broker" ||
		typeof lease.token !== "string" ||
		typeof lease.path !== "string" ||
		typeof lease.release !== "function"
	)
		throw new BrokerAgentError("broker_lease_required", "a held broker lease is required");
}

async function ensureAgentDirectory(agentDir: string): Promise<void> {
	try {
		await mkdir(agentDir, { mode: DIRECTORY_MODE });
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code !== "EEXIST") {
			if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
			await mkdir(dirname(agentDir), { recursive: true, mode: DIRECTORY_MODE });
			await mkdir(agentDir, { mode: DIRECTORY_MODE });
		}
	}
	await assertAgentDirectory(agentDir);
}
async function pathExists(path: string): Promise<boolean> {
	try {
		await lstat(path);
		return true;
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return false;
		throw error;
	}
}

async function assertNoSymlinkAncestors(path: string): Promise<void> {
	let current = resolve(path);
	for (;;) {
		try {
			if ((await lstat(current)).isSymbolicLink())
				throw new BrokerAgentError("broker_agent_invalid_target", `symlink path component=${current}`);
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
		}
		const parent = dirname(current);
		if (parent === current) return;
		current = parent;
	}
}

async function assertProvisionJournalDirectory(path: string): Promise<void> {
	try {
		const info = await lstat(path);
		if (info.isSymbolicLink() || !info.isDirectory() || (info.mode & 0o777) !== DIRECTORY_MODE)
			throw new BrokerAgentError("broker_agent_unrecoverable", `journal directory invalid path=${path}`);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
	}
}

async function cleanupOrphanProvisionDirectories(provisionDir: string): Promise<void> {
	let names: string[];
	try {
		names = await readdir(provisionDir);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return;
		throw new BrokerAgentError("broker_agent_unrecoverable", `provision directory read failed: ${errorMessage(error)}`);
	}
	let removed = false;
	for (const name of names) {
		if (!/^(?:gen|prev)-[A-Za-z0-9_-]{6}$/.test(name)) continue;
		const path = join(provisionDir, name);
		const info = await lstat(path);
		if (info.isSymbolicLink() || !info.isDirectory() || (info.mode & 0o777) !== DIRECTORY_MODE)
			throw new BrokerAgentError("broker_agent_unrecoverable", `orphan generation invalid path=${path}`);
		await rm(path, { recursive: true });
		removed = true;
	}
	if (removed) await syncDirectory(provisionDir);
}

async function validateTargetEntries(agentDir: string): Promise<void> {
	try {
		for (const entry of BROKER_AGENT_ALLOWLIST) await brokerAgentEntryExists(entry, agentDir);
	} catch (error) {
		throw brokerAgentEntryRefusal(error);
	}
	for (const name of DB_FILES) await identityOrNull(join(agentDir, name));
}

function brokerAgentEntryRefusal(error: unknown): BrokerAgentError {
	if (error instanceof BrokerAgentError) return error;
	const message = error instanceof Error ? error.message : String(error);
	if (message.startsWith("broker_agent_symlink")) return new BrokerAgentError("broker_agent_symlink", message);
	if (message.startsWith("broker_agent_invalid_entry"))
		return new BrokerAgentError("broker_agent_invalid_entry", message);
	throw error;
}

async function ensureProvisionDirectory(home: string): Promise<void> {
	const layout = homeLayout(home);
	await mkdir(layout.brokerProvisionDir, { recursive: true, mode: DIRECTORY_MODE });
	await chmod(dirname(layout.brokerProvisionDir), DIRECTORY_MODE);
	await chmod(layout.brokerProvisionDir, DIRECTORY_MODE);
}

function pathsOverlap(left: string, right: string): boolean {
	const a = resolve(left);
	const b = resolve(right);
	return a === b || a.startsWith(`${b}${sep}`) || b.startsWith(`${a}${sep}`);
}

async function stageEntry(
	entry: BrokerAgentAllowlistEntry,
	sourcePath: string,
	stagePath: string,
	filtered?: string[],
	brokerAgentPath?: string,
	preserveBrokerOwnedRows = false,
): Promise<void> {
	if (entry.form === "sqlite") {
		const filteredProviders = snapshotAgentDbWithoutRotatingCredentials(sourcePath, stagePath);
		if (filtered) filtered.push(...filteredProviders);
		// Merge broker's existing rotating OAuth credentials if the broker agent.db exists
		if (brokerAgentPath && (await pathExists(brokerAgentPath))) {
			const discardedProviders = mergeRotatingOAuthCredentials(brokerAgentPath, stagePath, sourcePath, {
				preserveBrokerOwnedRows,
			});
			if (filtered) filtered.push(...discardedProviders);
		}
		assertNoSharedRotatingOAuthCredentials(stagePath, sourcePath);
		await chmod(stagePath, FILE_MODE);
		await syncFile(stagePath);
		return;
	}
	if (entry.form === "group") {
		await mkdir(stagePath, { mode: DIRECTORY_MODE });
		await chmod(stagePath, DIRECTORY_MODE);
		for (const name of entry.files) {
			const sourceFile = join(sourcePath, name);
			try {
				const info = await lstat(sourceFile);
				if (info.isSymbolicLink() || !info.isFile())
					throw new BrokerAgentError("broker_agent_symlink", `entry=${entry.name}/${name}`);
				await copyFile(sourceFile, join(stagePath, name));
				await chmod(join(stagePath, name), FILE_MODE);
				await syncFile(join(stagePath, name));
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
			}
		}
		if ((await readdir(stagePath)).length === 0)
			throw new BrokerAgentError("agent_source_missing", `entry=${entry.name}`);
		await syncDirectory(stagePath);
		return;
	}
	const info = await lstat(sourcePath);
	if (info.isSymbolicLink() || !info.isFile())
		throw new BrokerAgentError("broker_agent_symlink", `entry=${entry.name}`);
	await copyFile(sourcePath, stagePath);
	await chmod(stagePath, FILE_MODE);
	await syncFile(stagePath);
}

function targetComponents(entry: BrokerAgentAllowlistEntry): readonly string[] {
	return entry.name === "agent.db" ? DB_FILES : [entry.name];
}

async function identityOrNull(path: string): Promise<FileIdentity | null> {
	try {
		const info = await lstat(path);
		if (info.isSymbolicLink() || (!info.isFile() && !info.isDirectory()))
			throw new BrokerAgentError("broker_agent_invalid_entry", `path=${path}`);
		if (info.isFile() && info.nlink !== 1)
			throw new BrokerAgentError("broker_agent_invalid_entry", `hard_link=${path}`);
		return { dev: info.dev, ino: info.ino, size: info.size };
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
		throw error;
	}
}

function isLegacyAgentDbRecord(entry: BrokerAgentAllowlistEntry, record: JournalEntry): boolean {
	return entry.name === "agent.db" && !Object.hasOwn(record.original ?? {}, "agent.db-journal");
}

function rollbackComponents(entry: BrokerAgentAllowlistEntry, record: JournalEntry): readonly string[] {
	if (entry.name !== "agent.db") return [entry.name];
	// Base-version journals recorded only the pre-existing SQLite components. Iterate exactly
	// what that journal recorded instead of requiring the newer sidecar identity.
	return isLegacyAgentDbRecord(entry, record) ? LEGACY_DB_FILES : DB_FILES;
}

async function rollbackJournal(agentDir: string, provisionDir: string, journal: ProvisionJournal): Promise<void> {
	await validateRollbackJournal(agentDir, journal);
	let legacyAgentDb = false;
	for (const name of journal.selected) {
		const entry = entryByName(name);
		const record = journal.entries[name];
		if (!entry || !record) throw new BrokerAgentError("broker_agent_unrecoverable", `unknown journal entry=${name}`);
		if (isLegacyAgentDbRecord(entry, record)) legacyAgentDb = true;
		for (const component of rollbackComponents(entry, record)) {
			const targetPath = join(agentDir, component);
			const previousPath = join(journal.prevDir, component);
			const targetIdentity = await identityOrNull(targetPath);
			const oldIdentity = record.original?.[component] ?? null;
			const stageIdentity = component === entry.name ? record.stagedIdentity : undefined;
			if (targetIdentity && sameIdentity(targetIdentity, stageIdentity))
				await rm(targetPath, { recursive: true, force: true });
			if (oldIdentity && (await identityOrNull(previousPath))) await rename(previousPath, targetPath);
		}
		const stagePath = brokerAgentEntryPath(entry, journal.stagedDir);
		if (await identityOrNull(stagePath)) await rm(stagePath, { recursive: true, force: true });
	}
	if (legacyAgentDb) await recoverLegacyAgentDbSidecar(agentDir);
	await syncDirectory(agentDir);
	await syncDirectoryIfExists(journal.prevDir);
	await syncDirectoryIfExists(journal.stagedDir);
	await rm(journal.stagedDir, { recursive: true, force: true });
	await rm(journal.prevDir, { recursive: true, force: true });
	await rm(join(provisionDir, "journal.json"), { force: true });
	await syncDirectory(provisionDir);
}

async function recoverLegacyAgentDbSidecar(agentDir: string): Promise<void> {
	const sidecarPath = join(agentDir, "agent.db-journal");
	let sidecarInfo: Stats;
	try {
		sidecarInfo = await lstat(sidecarPath);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return;
		throw new BrokerAgentError("broker_agent_unrecoverable", `agent.db-journal stat failed: ${errorMessage(error)}`);
	}
	if (sidecarInfo.isSymbolicLink() || !sidecarInfo.isFile() || sidecarInfo.nlink !== 1)
		throw new BrokerAgentError(
			"broker_agent_unrecoverable",
			"legacy agent.db-journal must be a regular file with one link",
		);
	const dbPath = join(agentDir, "agent.db");
	const dbInfo = await lstat(dbPath).catch((error) => {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
		throw error;
	});
	if (!dbInfo || dbInfo.isSymbolicLink() || !dbInfo.isFile() || dbInfo.nlink !== 1)
		throw new BrokerAgentError(
			"broker_agent_unrecoverable",
			"legacy agent.db-journal cannot recover a missing or invalid agent.db",
		);
	try {
		recoverAgentDbJournal(dbPath);
	} catch (error) {
		throw new BrokerAgentError(
			"broker_agent_unrecoverable",
			`legacy agent.db-journal recovery failed: ${errorMessage(error)}`,
		);
	}
}

async function validateRollbackJournal(agentDir: string, journal: ProvisionJournal): Promise<void> {
	for (const name of journal.selected) {
		const entry = entryByName(name);
		const record = journal.entries[name];
		if (!entry || !record || typeof record.original !== "object")
			throw new BrokerAgentError("broker_agent_unrecoverable", `unknown journal entry=${name}`);
		if (isLegacyAgentDbRecord(entry, record)) {
			// Base journals never managed the sidecar, so its presence in the previous generation
			// is outside what this journal can restore or safely remove.
			if (await identityOrNull(join(journal.prevDir, "agent.db-journal")))
				throw new BrokerAgentError("broker_agent_unrecoverable", "unexpected previous entry=agent.db-journal");
		}
		for (const component of rollbackComponents(entry, record)) {
			if (!Object.hasOwn(record.original ?? {}, component))
				throw new BrokerAgentError("broker_agent_unrecoverable", `journal identity missing entry=${component}`);
			const oldIdentity = record.original?.[component] ?? null;
			const previousIdentity = await identityOrNull(join(journal.prevDir, component));
			const targetIdentity = await identityOrNull(join(agentDir, component));
			const stageIdentity = component === entry.name ? record.stagedIdentity : undefined;
			if (oldIdentity && previousIdentity && !sameIdentity(oldIdentity, previousIdentity))
				throw new BrokerAgentError("broker_agent_unrecoverable", `previous identity mismatch entry=${component}`);
			if (!oldIdentity && previousIdentity)
				throw new BrokerAgentError("broker_agent_unrecoverable", `unexpected previous entry=${component}`);
			if (oldIdentity && !previousIdentity && !sameIdentity(oldIdentity, targetIdentity))
				throw new BrokerAgentError("broker_agent_unrecoverable", `original missing entry=${component}`);
			if (targetIdentity && !sameIdentity(targetIdentity, oldIdentity) && !sameIdentity(targetIdentity, stageIdentity))
				throw new BrokerAgentError("broker_agent_unrecoverable", `unexpected target entry=${component}`);
			if (oldIdentity && previousIdentity && targetIdentity && sameIdentity(targetIdentity, oldIdentity))
				throw new BrokerAgentError("broker_agent_unrecoverable", `duplicate original entry=${component}`);
			if (component === entry.name) {
				const stagedIdentity = await identityOrNull(brokerAgentEntryPath(entry, journal.stagedDir));
				if (stagedIdentity && !sameIdentity(stagedIdentity, stageIdentity))
					throw new BrokerAgentError("broker_agent_unrecoverable", `staged identity mismatch entry=${name}`);
				if (stagedIdentity && targetIdentity && sameIdentity(stagedIdentity, targetIdentity))
					throw new BrokerAgentError("broker_agent_unrecoverable", `duplicate staged entry=${name}`);
			}
		}
	}
}

async function finishCommit(provisionDir: string, journal: ProvisionJournal): Promise<void> {
	const previousDir = join(provisionDir, "previous");
	const prevExists = await identityOrNull(journal.prevDir);
	const previousExists = await identityOrNull(previousDir);
	if (prevExists) {
		await rm(previousDir, { recursive: true, force: true });
		// The replaced database may still contain legacy copied rotating OAuth rows.
		// Keep the old configuration generation, but never retain live credential files.
		await removeRetainedDatabaseFiles(journal.prevDir);
		await rename(journal.prevDir, previousDir);
		await syncDirectory(provisionDir);
	} else if (!previousExists) {
		await mkdir(previousDir, { mode: DIRECTORY_MODE });
		await chmod(previousDir, DIRECTORY_MODE);
		await syncDirectory(provisionDir);
	} else {
		await removeRetainedDatabaseFiles(previousDir);
	}
	await rm(journal.stagedDir, { recursive: true, force: true });
	await rm(join(provisionDir, "journal.json"), { force: true });
	await syncDirectory(provisionDir);
}

async function removeRetainedDatabaseFiles(directory: string): Promise<void> {
	for (const name of DB_FILES) await rm(join(directory, name), { recursive: true, force: true });
	await syncDirectory(directory);
}

async function writeJsonAtomic(directory: string, destination: string, value: unknown): Promise<void> {
	const temporary = `${destination}.${randomUUID()}.tmp`;
	try {
		await writeFile(temporary, `${JSON.stringify(value, null, 2)}\n`, { mode: FILE_MODE });
		await chmod(temporary, FILE_MODE);
		await syncFile(temporary);
		await rename(temporary, destination);
		await syncDirectory(directory);
	} finally {
		await rm(temporary, { force: true }).catch(() => {});
	}
}

async function readManifest(path: string): Promise<BrokerAgentManifest | undefined> {
	let info: Stats;
	try {
		info = await lstat(path);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
		throw new BrokerAgentError("broker_agent_unrecoverable", `manifest stat failed: ${errorMessage(error)}`);
	}
	if (info.isSymbolicLink() || !info.isFile() || info.nlink !== 1 || (info.mode & 0o777) !== FILE_MODE)
		throw new BrokerAgentError("broker_agent_unrecoverable", "manifest must be a regular 0600 file with one link");
	try {
		const value: unknown = JSON.parse(await readFile(path, "utf8"));
		if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("not an object");
		const manifest = value as Partial<BrokerAgentManifest>;
		if (
			(manifest.version !== 2 && manifest.version !== 3) ||
			typeof manifest.genId !== "string" ||
			!manifest.entries ||
			typeof manifest.entries !== "object" ||
			Array.isArray(manifest.entries) ||
			(manifest.filteredProviders !== undefined &&
				(!Array.isArray(manifest.filteredProviders) ||
					!manifest.filteredProviders.every((provider) => typeof provider === "string" && provider.length > 0))) ||
			(manifest.filteredProvidersNotified !== undefined && typeof manifest.filteredProvidersNotified !== "boolean")
		)
			throw new Error("invalid manifest fields");
		return manifest as BrokerAgentManifest;
	} catch (error) {
		throw new BrokerAgentError("broker_agent_unrecoverable", `manifest invalid: ${errorMessage(error)}`);
	}
}

function parseJournal(value: unknown, provisionDir: string): ProvisionJournal {
	if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("not an object");
	const journal = value as Partial<ProvisionJournal>;
	if (
		journal.version !== 1 ||
		journal.phase !== "swap" ||
		typeof journal.genId !== "string" ||
		!/^[A-Za-z0-9_-]{6}$/.test(journal.genId) ||
		!Array.isArray(journal.selected) ||
		journal.selected.length === 0 ||
		new Set(journal.selected).size !== journal.selected.length ||
		!journal.entries ||
		typeof journal.entries !== "object" ||
		Array.isArray(journal.entries)
	)
		throw new Error("invalid journal fields");
	const expectedStage = join(provisionDir, `gen-${journal.genId}`);
	const expectedPrevious = join(provisionDir, `prev-${journal.genId}`);
	if (journal.stagedDir !== expectedStage || journal.prevDir !== expectedPrevious)
		throw new Error("journal paths do not match generation");
	for (const name of journal.selected) {
		if (typeof name !== "string" || !entryByName(name) || !journal.entries[name])
			throw new Error(`unknown journal entry=${String(name)}`);
	}
	return journal as ProvisionJournal;
}

function entryByName(name: string): BrokerAgentAllowlistEntry | undefined {
	return BROKER_AGENT_ALLOWLIST.find((entry) => entry.name === name);
}

function sameIdentity(left: FileIdentity | null | undefined, right: FileIdentity | null | undefined): boolean {
	return (
		left !== null &&
		left !== undefined &&
		right !== null &&
		right !== undefined &&
		left.dev === right.dev &&
		left.ino === right.ino &&
		left.size === right.size
	);
}

async function syncFile(path: string): Promise<void> {
	const handle = await open(path, "r+");
	try {
		await handle.sync();
	} finally {
		await handle.close();
	}
}

async function syncDirectory(path: string): Promise<void> {
	const handle = await open(path, "r");
	try {
		await handle.sync();
	} finally {
		await handle.close();
	}
}
async function syncDirectoryIfExists(path: string): Promise<void> {
	try {
		await syncDirectory(path);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
	}
}

function asBrokerAgentError(error: unknown): BrokerAgentError {
	if (error instanceof BrokerAgentError) return error;
	return new BrokerAgentError("broker_agent_failed_restored", errorMessage(error));
}

function errorMessage(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}
