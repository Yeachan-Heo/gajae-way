import { chmod, lstat, mkdir, realpath } from "node:fs/promises";
import { hostname } from "node:os";
import { join, resolve } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import { type CliEngine, isCliEngine, RUNTIME_ENGINES, type RuntimeEngine } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../config";
import { assertNoRestoreJournal, withGatewayLease } from "../offline";
import { loadGjcProfiles, validateCliModelSelectionSync } from "../orchestrator/cli-profiles";
import { type CliProcessControl, fencePriorCliProducers } from "../orchestrator/cli-session-port";
import { Store } from "../store";
import type { StoreCore } from "../store/core";
import type { BrokerAuthority } from "../store/groups/bindings";
import { parseModelSelection } from "../store/groups/bindings";
import { writeBackup } from "./backup";
import { writeOpenWorkExport } from "./open-work-export";
export interface CutoverReceipt {
	readonly snapshotId: string;
	readonly oldAuthority: BrokerAuthority | null;
	readonly targetAuthority: BrokerAuthority;
	readonly backup: { readonly path: string; readonly sha256: string };
	readonly openWorkExport: {
		readonly path: string;
		readonly sha256: string;
		readonly counts: ReturnType<typeof writeOpenWorkExport>["counts"];
	};
}

function diagnostic(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

const GJC_THINKING_LEVELS = new Set(["off", "minimal", "low", "medium", "high", "xhigh", "max"]);
const AGY_PROVIDER_PREFIX = "google-antigravity/";

/**
 * Whether a direct string selection satisfies the GJC selector contract:
 * `provider/model` with an optional known `:thinking` suffix. A CLI engine's bare
 * model ids and AGY provider-prefixed ids are not GJC-resolvable.
 */
function gjcSelectorCompatible(selection: string): boolean {
	const trimmed = selection.trim();
	if (!trimmed || trimmed !== selection || /\s/.test(trimmed)) return false;
	if (trimmed.startsWith(AGY_PROVIDER_PREFIX)) return false;
	let base = trimmed;
	const at = base.lastIndexOf(":");
	if (at > 0 && GJC_THINKING_LEVELS.has(base.slice(at + 1))) base = base.slice(0, at);
	const parts = base.split("/");
	return parts.length >= 2 && parts.every((part) => part.length > 0);
}

function gjcSelectionCompatible(
	selection: ReturnType<typeof parseModelSelection>,
	profiles: ReadonlyMap<string, unknown>,
): boolean {
	if (selection === undefined) return false;
	return typeof selection === "string" ? gjcSelectorCompatible(selection) : profiles.has(selection.preset);
}

/**
 * The engine that stored an override: CLI authorities carry `<engine>:` in their
 * identity, while a GJC authority carries `gjc:`. Older or foreign identities
 * report undefined and are treated as a different engine.
 */
function recordedEngine(authority: BrokerAuthority | null): RuntimeEngine | undefined {
	const prefix = authority?.identity.split(":", 1)[0];
	return prefix !== undefined && (RUNTIME_ENGINES as readonly string[]).includes(prefix)
		? (prefix as RuntimeEngine)
		: undefined;
}

/**
 * A bare selector or unresolved preset names no provider or engine, so it is only
 * portable to the same CLI engine that stored it. A GJC profile or provider-prefixed
 * selector can be validated for the target engine directly.
 */
function cliBareSelection(
	selection: NonNullable<ReturnType<typeof parseModelSelection>>,
	profiles: ReadonlyMap<string, unknown>,
): boolean {
	if (typeof selection === "string") return !selection.includes("/");
	const preset = selection.preset.trim();
	return !profiles.has(preset) && !preset.includes("/");
}

function cliSelectionCompatible(
	engine: CliEngine,
	selection: ReturnType<typeof parseModelSelection>,
	profiles: ReadonlyMap<string, unknown>,
	agentDir: string | undefined,
	rejectBareFromOtherEngine: boolean,
): boolean {
	if (selection === undefined) return false;
	if (!validateCliModelSelectionSync(engine, selection, agentDir).ok) return false;
	return !(rejectBareFromOtherEngine && cliBareSelection(selection, profiles));
}

async function prepareBackupsDir(home: string): Promise<string> {
	const path = homeLayout(home).backupsDir;
	await mkdir(path, { recursive: true, mode: 0o700 });
	const info = await lstat(path);
	if (!info.isDirectory() || info.isSymbolicLink()) throw new Error(`backup_directory_invalid path=${path}`);
	await chmod(path, 0o700);
	return path;
}

/**
 * Materializes a fresh CLI engine state directory without weakening canonical-path
 * matching: an existing symlink is followed only if its canonical target is a
 * directory, and a dangling or non-directory target is rejected.
 */
async function prepareCliStateDir(engine: CliEngine, path: string): Promise<string> {
	let info: Awaited<ReturnType<typeof lstat>>;
	try {
		info = await lstat(path);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
		await mkdir(path, { recursive: true, mode: 0o700 });
		info = await lstat(path);
	}
	if (info.isSymbolicLink()) {
		const canonical = await realpath(path);
		if (!(await lstat(canonical)).isDirectory()) throw new Error(`${engine}_state_dir_invalid path=${path}`);
		return canonical;
	}
	if (!info.isDirectory()) throw new Error(`${engine}_state_dir_invalid path=${path}`);
	return await realpath(path);
}

export async function runCutover(input: {
	readonly config: GatewayConfig;
	readonly agentDir: string;
	/** Test seam for process inspection/termination of prior CLI producers. */
	readonly processControl?: CliProcessControl;
	readonly now?: () => number;
	readonly sleep?: (ms: number) => Promise<void>;
}): Promise<number> {
	const { config, agentDir } = input;
	try {
		return await withGatewayLease(config.home, async () => {
			await assertNoRestoreJournal(config.home);
			const engine = config.engine ?? "gjc";
			const expectedDir = isCliEngine(engine)
				? (config[engine]?.stateDir ?? homeLayout(config.home).cliStateDir(engine))
				: config.gjc?.agentDir;
			const expectedLabel = isCliEngine(engine) ? `config.${engine}.stateDir` : "config.gjc.agentDir";
			const expectedPath = expectedDir
				? isCliEngine(engine)
					? await prepareCliStateDir(engine, expectedDir)
					: await realpath(expectedDir).catch(() => resolve(expectedDir))
				: undefined;
			const targetPath = await realpath(agentDir);
			if (!expectedPath || targetPath !== expectedPath) {
				throw new Error(`cutover_config_mismatch: --agent-dir must resolve to ${expectedLabel}`);
			}
			const targetAuthority: BrokerAuthority = {
				canonicalAgentDir: targetPath,
				identity: `${engine}:${targetPath}`,
			};
			const database = await Store.openAdministrative(config.dbPath);
			try {
				const recordedAuthority = database.bindings.authority;
				if (
					recordedAuthority !== null &&
					recordedAuthority.canonicalAgentDir === targetAuthority.canonicalAgentDir &&
					recordedAuthority.identity === targetAuthority.identity
				)
					throw new Error("cutover_already_targets_agent_dir");
				if (database.bindings.hasCutoverTarget(targetAuthority)) throw new Error("cutover_target_reused");

				// A daemon killed abruptly can leave a CLI producer child alive past
				// the released gateway lease. Confirm every persisted prior-engine
				// producer is stopped before switching authority, or refuse the switch.
				const producerFence = await fencePriorCliProducers({
					database,
					...(input.processControl === undefined ? {} : { processControl: input.processControl }),
					...(input.now === undefined ? {} : { now: input.now }),
					...(input.sleep === undefined ? {} : { sleep: input.sleep }),
				});
				if (producerFence.unresolved.length > 0) {
					const detail = producerFence.unresolved
						.map((item) => `engine=${item.engine} key=${item.key} pid=${item.pid} reason=${item.reason}`)
						.join(", ");
					throw new Error(`cutover_refused_unresolved_producer ${detail}`);
				}
				if (producerFence.stopped > 0) console.info(`cutover_prior_producers_stopped count=${producerFence.stopped}`);

				const backupsDir = await prepareBackupsDir(config.home);
				const stamp = new Date().toISOString().replace(/[:.]/g, "-");
				const backupPath = join(backupsDir, `pre-cutover-${stamp}.db`);
				const backup = await writeBackup(database.core, backupPath);
				let openWork: ReturnType<StoreCore["collectOpenWork"]>;
				let openWorkExport: ReturnType<typeof writeOpenWorkExport>;
				try {
					openWork = database.core.collectOpenWork("replayable");
					openWorkExport = writeOpenWorkExport(backup.path, {
						...openWork,
						reason: "cutover",
						schemaVersion: database.schemaVersion,
						authority: recordedAuthority,
					});
					console.info(
						`open_work_exported reason=cutover path=${openWorkExport.path} sha256=${openWorkExport.sha256} counts=${JSON.stringify(openWorkExport.counts)}`,
					);
				} catch (error) {
					console.error(`open_work_export_failed ${diagnostic(error)}`);
					return 1;
				}
				let census: ReturnType<Store["inspectBrokerAuthority"]>;
				try {
					census = database.inspectBrokerAuthority();
				} catch (error) {
					census = {
						authority: recordedAuthority,
						populated: true,
						openInbound: openWork.inbound.length,
						openWork:
							openWork.work.laneJobs.length +
							openWork.work.attempts.length +
							openWork.work.laneReports.length +
							openWork.work.queued.length +
							openWork.work.invalid.length,
						openMonitors: openWork.monitors.length,
					};
					console.error(`cutover_census_invalid ${diagnostic(error)}`);
				}
				const report = openWork;
				console.log(
					JSON.stringify(
						{ schemaVersion: database.schemaVersion, authority: recordedAuthority, counts: census, openWork: report },
						null,
						2,
					),
				);
				// A conversation or monitor override must be resolvable by the target
				// engine, not the one that stored it. A previous CLI engine can leave a
				// bare or provider-prefixed string that only it resolves; a fresh GJC
				// authority must never consume it as a profile id or provider selector,
				// so clear exactly the incompatible rows in the cutover transaction
				// instead of failing every later turn with invalid_model/model_not_found.
				const invalidModelOverrides: string[] = [];
				const invalidMonitorModels: string[] = [];
				if (engine === "gjc") {
					const profiles = await loadGjcProfiles(targetPath);
					for (const override of database.bindings.modelOverrides()) {
						if (!gjcSelectionCompatible(override.selection, profiles)) invalidModelOverrides.push(override.originKey);
					}
					for (const row of database.monitors.rows()) {
						if (row.model_json === null) continue;
						let parsed: unknown;
						try {
							parsed = JSON.parse(row.model_json);
						} catch {
							parsed = undefined;
						}
						if (!gjcSelectionCompatible(parseModelSelection(parsed), profiles))
							invalidMonitorModels.push(row.monitor_id);
					}
				} else {
					const profiles = await loadGjcProfiles(config.gjc.agentDir);
					const engineChanged = recordedEngine(recordedAuthority) !== engine;
					const compatible = (selection: ReturnType<typeof parseModelSelection>) =>
						cliSelectionCompatible(engine, selection, profiles, config.gjc.agentDir, engineChanged);
					for (const override of database.bindings.modelOverrides()) {
						if (!compatible(override.selection)) invalidModelOverrides.push(override.originKey);
					}
					for (const row of database.monitors.rows()) {
						if (row.model_json === null) continue;
						let parsed: unknown;
						try {
							parsed = JSON.parse(row.model_json);
						} catch {
							parsed = undefined;
						}
						if (!compatible(parseModelSelection(parsed))) invalidMonitorModels.push(row.monitor_id);
					}
				}
				if (invalidModelOverrides.length > 0)
					console.info(`cutover_model_overrides_invalidated count=${invalidModelOverrides.length}`);
				if (invalidMonitorModels.length > 0)
					console.info(`cutover_monitor_models_invalidated count=${invalidMonitorModels.length}`);
				const at = new Date().toISOString();
				const evidence = {
					host: hostname(),
					at,
					backup: backup.path,
					sha256: backup.sha256,
					census,
					openWorkExport,
					modelOverrides: { invalidated: invalidModelOverrides.length, origins: invalidModelOverrides },
					monitorModels: { invalidated: invalidMonitorModels.length, monitors: invalidMonitorModels },
				};
				const snapshotId = database.transaction((tx) => {
					const id = database.bindings.cutoverBrokerAuthority(tx, {
						expectedAuthority: recordedAuthority,
						targetAuthority,
						evidence: JSON.stringify(evidence),
						disposition: "quarantine",
						invalidateModelOverrides: invalidModelOverrides,
					});
					for (const monitorId of invalidMonitorModels) database.monitors.clearModel(tx, monitorId);
					return id;
				});
				const receipt: CutoverReceipt = {
					snapshotId,
					oldAuthority: recordedAuthority,
					targetAuthority,
					backup: { path: backup.path, sha256: backup.sha256 },
					openWorkExport,
				};
				console.log(JSON.stringify({ event: "cutover_receipt", ...receipt }, null, 2));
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
