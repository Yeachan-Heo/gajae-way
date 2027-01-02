import { lstat } from "node:fs/promises";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import {
	CONFIG_SCHEMA_VERSION,
	ConfigError,
	type ConfigOverrides,
	DEFAULT_SESSIONS_MAX_LIVE_HOSTS,
	DEFAULT_WORK_MAX_LANES,
	type GatewayConfig,
	type GatewayConfigFile,
	gatewayHome,
	isCliEngine,
	parseConfigFile,
	type ReloadResult,
} from "@gajae-gateway/protocol";
import { validateCliModelSelection } from "./orchestrator/cli-profiles";

export * from "@gajae-gateway/protocol";

/**
 * Size of the runtime client's process pool. A CLI engine holds a slot for a
 * whole turn, so work lanes need slots beside the persona sessions; GJC uses
 * its pool only for short commands.
 */
export function runtimePoolSize(config: GatewayConfig): number {
	const hosts = config.sessions?.maxLiveHosts ?? DEFAULT_SESSIONS_MAX_LIVE_HOSTS;
	return isCliEngine(config.engine) ? hosts + (config.work?.maxLanes ?? DEFAULT_WORK_MAX_LANES) : hosts;
}

function migrateSocketPath(value: string): string {
	return isAbsolute(value) ? value : resolve(process.cwd(), value);
}

export async function loadConfig(
	options: {
		readonly home?: string;
		readonly env?: NodeJS.ProcessEnv;
		readonly overrides?: ConfigOverrides;
		/**
		 * Require config.json to exist and be readable. Absent means defaults, which
		 * is right at BOOT and wrong on RELOAD: publishing defaults over live policy
		 * drops mentionAllowlist and channels and opens a mention-gated room. The
		 * check lives here, next to the read, so there is no window between a
		 * caller's stat and this one — and so a future reload-ish caller cannot
		 * reintroduce the hole by forgetting to guard.
		 */
		readonly requireFile?: boolean;
	} = {},
): Promise<GatewayConfig> {
	const home = resolve(options.home ?? gatewayHome(options.env));
	const configPath = join(home, "config.json");
	let fileConfig: GatewayConfigFile = { schemaVersion: CONFIG_SCHEMA_VERSION };
	let raw: string | undefined;
	try {
		raw = await Bun.file(configPath).text();
	} catch (error) {
		const code = (error as NodeJS.ErrnoException).code;
		// ENOENT is genuinely "no configuration", and defaults are correct for a
		// first boot. Anything else (EISDIR, EACCES, EIO) is a config file that
		// EXISTS and cannot be read, which must never silently become a
		// defaults-only open policy — not at reload, and not at boot either.
		//
		// A DANGLING SYMLINK also reports ENOENT while the directory entry plainly
		// exists, so lstat decides: an entry that is there but unresolvable is
		// unreadable, not absent. Without this, config.json symlinked into a
		// dotfiles repo whose target moved booted the daemon on defaults.
		const entryExists = await lstat(configPath).then(
			() => true,
			() => false,
		);
		if (options.requireFile || code !== "ENOENT" || entryExists)
			throw new ConfigError(
				"config_invalid",
				`${configPath} is ${code === "ENOENT" && !entryExists ? "missing" : `unreadable (${code ?? "unknown"})`}${options.requireFile ? "; keeping the previous configuration" : "; refusing to start on defaults"}`,
			);
	}
	if (raw !== undefined) {
		try {
			fileConfig = parseConfigFile(JSON.parse(raw));
		} catch (error) {
			if (error instanceof ConfigError) throw error;
			throw new ConfigError("config_invalid", `could not parse ${configPath}`);
		}
	}
	const overrides = options.overrides ?? {};
	const layout = homeLayout(home);
	const overrideSocketPath = overrides.socketPath === undefined ? undefined : migrateSocketPath(overrides.socketPath);
	const socketPath = overrideSocketPath ?? fileConfig.socketPath ?? join(home, "gateway.sock");
	if (!isAbsolute(socketPath)) throw new ConfigError("config_invalid", "socketPath must be an absolute path");
	const config: GatewayConfig = {
		...fileConfig,
		engine: fileConfig.engine ?? "gjc",
		gjc: { ...fileConfig.gjc, agentDir: fileConfig.gjc?.agentDir ?? layout.brokerAgentDir },
		agy: { ...fileConfig.agy, stateDir: fileConfig.agy?.stateDir ?? layout.cliStateDir("agy") },
		claude: { ...fileConfig.claude, stateDir: fileConfig.claude?.stateDir ?? layout.cliStateDir("claude") },
		codex: { ...fileConfig.codex, stateDir: fileConfig.codex?.stateDir ?? layout.cliStateDir("codex") },
		home,
		configPath,
		socketPath,
		dbPath: overrides.dbPath ?? fileConfig.dbPath ?? join(home, "gateway.db"),
		logVerbosity: overrides.logVerbosity ?? fileConfig.logVerbosity ?? "info",
		stallTimeoutMs: fileConfig.stallTimeoutMs ?? 120_000,
	};
	if (isCliEngine(config.engine) && config.model !== undefined) {
		const validation = await validateCliModelSelection(config.engine, config.model, config.gjc.agentDir);
		if (!validation.ok) throw new ConfigError("config_invalid", validation.error);
		return { ...config, model: validation.selection };
	}
	return config;
}

/**
 * Re-reads config.json and publishes ONLY the reloadable fields, so the daemon
 * can never end up half-applied: a parse or validation error retains the current
 * config untouched, and an edited restart-only field is reported rather than
 * silently ignored or half-honoured.
 */
export async function reloadConfig(current: GatewayConfig, overrides: ConfigOverrides = {}): Promise<ReloadResult> {
	let candidate: GatewayConfig;
	try {
		candidate = await loadConfig({ home: current.home, overrides, requireFile: true });
	} catch (error) {
		const diagnostic =
			error instanceof ConfigError
				? { code: error.code, message: error.message }
				: { code: "config_invalid" as const, message: "configuration reload failed" };
		return { ok: false, config: current, diagnostics: [diagnostic] };
	}
	// The SDK cannot reset a live session to an unspecified GJC default.
	const modelRemoval = current.model !== undefined && candidate.model === undefined;
	// Loading for a different candidate engine normalizes `model` for that engine
	// (for example resolving a GJC profile preset into the engine's own selector). The
	// running engine is restart-required, so publishing that selection live would
	// hand a selection normalized for the other engine to the active session port.
	const modelDeferredForEngine =
		(candidate.engine ?? "gjc") !== (current.engine ?? "gjc") && !Bun.deepEquals(candidate.model, current.model);
	const modelRestartRequired = modelRemoval || modelDeferredForEngine;
	const changed = RELOADABLE_FIELDS.filter(
		(field) => !(field === "model" && modelRestartRequired) && !Bun.deepEquals(candidate[field], current[field]),
	);
	const restartRequired: string[] = RESTART_REQUIRED_FIELDS.filter(
		(field) => !Bun.deepEquals(candidate[field], current[field]),
	);
	if (modelRestartRequired) restartRequired.push("model");
	const ignored = UNCONSUMED_FIELDS.filter((field) => !Bun.deepEquals(candidate[field], current[field]));
	const next: Record<string, unknown> = { ...current };
	for (const field of RELOADABLE_FIELDS) {
		if (field === "model" && modelRestartRequired) continue;
		if (candidate[field] === undefined) delete next[field];
		else next[field] = candidate[field];
	}
	return { ok: true, config: next as unknown as GatewayConfig, changed, restartRequired, ignored };
}

/**
 * Fields genuinely re-read at runtime: `mentionAllowlist` (server.ts chat dispatch +
 * engagement/policy.ts), channels (engagement gates), `botAudience` (bot budgets,
 * resolved per inbound message), `stallTimeoutMs` (tail liveness alarms) and
 * `sessions` (persona host cap, host retirement, and idle session reset, applied
 * to the next bind and sweep), `model` (applied to inherited sessions at their
 * next turn), `restartNotice` (read when the next restart drain starts or
 * closes), and `threadSummonMirror` (read per terminal reply to decide whether
 * to mirror a thread-root summon answer). Removing a configured model requires
 * restart because GJC has no live reset to its unspecified default.
 */
export const RELOADABLE_FIELDS = [
	"mentionAllowlist",
	"channels",
	"stallTimeoutMs",
	"model",
	"dmPolicy",
	"botAudience",
	"handoffTargets",
	"sessions",
	"restartNotice",
	"locale",
	"slack",
	"threadSummonMirror",
] as const;

/** Fields bound to live startup resources and therefore changeable only by restart. */
export const RESTART_REQUIRED_FIELDS = [
	"socketPath",
	"dbPath",
	"serviceTier",
	"credentials",
	"webhook",
	"watcherRoots",
	"scriptRoot",
	"outboundFileRoots",
	"runtime",
	"ownerTarget",
	"monitorContextFailureRollThreshold",
	"monitorCatchUp",
	"memory",
	"work",
	"engine",
	"gjc",
	"agy",
	"claude",
	"codex",
	"sqlite",
] as const;

/**
 * Parsed and validated, but read by nothing: `logVerbosity` has no consumer in
 * any package (every log site is an unconditional console call). Editing it can
 * therefore neither be applied nor fixed by a restart, so a reload reports it as
 * ignored instead of claiming `applied=[logVerbosity]` for a no-op.
 */
export const UNCONSUMED_FIELDS = ["logVerbosity"] as const;

/**
 * Compile-time proof that every config field is classified. Add a field to
 * GatewayConfigFile without deciding whether it is live, restart-only, or
 * unconsumed and this stops building — silently ignoring an edited field is the
 * behaviour the reload path exists to eliminate.
 */
type ClassifiedField =
	| (typeof RELOADABLE_FIELDS)[number]
	| (typeof RESTART_REQUIRED_FIELDS)[number]
	| (typeof UNCONSUMED_FIELDS)[number]
	| "schemaVersion";
export type UnclassifiedConfigField = Exclude<keyof GatewayConfigFile, ClassifiedField>;
export const CONFIG_PARTITION_IS_EXHAUSTIVE: UnclassifiedConfigField extends never ? true : false = true;

export function configDirectory(config: GatewayConfig): string {
	return dirname(config.configPath);
}
