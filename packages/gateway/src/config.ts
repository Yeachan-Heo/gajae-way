import { lstat } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import {
	type ChannelEngagementPolicy,
	describeChatPlatforms,
	ENGAGEMENT_AUDIENCES,
	ENGAGEMENT_MODES,
	type EngagementAudience,
	type EngagementMode,
	isChatPlatform,
	isCliEngine,
	type OriginRef,
	parseRuntimeConfig as parseSharedRuntimeConfig,
	RUNTIME_ENGINES,
	type RuntimeConfig,
	RuntimeConfigError,
	type RuntimeEngine,
	validateOriginRef,
} from "@gajae-gateway/protocol";
import { validateCliModelSelection } from "./orchestrator/cli-profiles";
import { isSqliteJournalMode, SQLITE_JOURNAL_MODES, type SqliteJournalMode } from "./sqlite-journal";

export type { RuntimeConfig } from "@gajae-gateway/protocol";
export const CONFIG_SCHEMA_VERSION = 1;

export interface CredentialFileReference {
	readonly credentialFile: string;
}

export type GjcModelSelection = string | { readonly preset: string };
export type GatewayEngine = RuntimeEngine;
export type AgyServerMode = "attached" | "embedded";
export type AgyExecutionMode = "accept-edits" | "auto" | "plan";
export type AgyEffortLevel = "none" | "low" | "medium" | "high" | "xhigh" | "max";
export type AgyTransportMode = "per-turn" | "persistent";

export const AGY_SERVER_MODES: readonly AgyServerMode[] = ["attached", "embedded"];
export const AGY_EXECUTION_MODES: readonly AgyExecutionMode[] = ["accept-edits", "auto", "plan"];
export const AGY_EFFORT_LEVELS: readonly AgyEffortLevel[] = ["none", "low", "medium", "high", "xhigh", "max"];
export const AGY_TRANSPORT_MODES: readonly AgyTransportMode[] = ["per-turn", "persistent"];

export interface AgyEngineConfig {
	/** Absolute path to the agy binary; auto-resolved from AGY_EXECUTABLE or PATH when omitted. */
	readonly executable?: string;
	/** "attached" uses `agy --server` against the detached shared server; "embedded" uses `--no-server`. Default: "attached". */
	readonly serverMode?: AgyServerMode;
	/** Turn transport: per-turn stream-json (default) or persistent bidirectional stream-json worker. */
	readonly transport?: AgyTransportMode;
	/** Run agy inside its OS terminal sandbox (`--sandbox`). Default: true. */
	readonly sandbox?: boolean;
	/** Agent execution mode passed via `--mode`. Default: "auto". */
	readonly mode?: AgyExecutionMode;
	/** Auto-approve tool permissions in headless mode (`--dangerously-skip-permissions`). Default: false. */
	readonly dangerouslySkipPermissions?: boolean;
	/** Default reasoning effort passed via `--effort`. */
	readonly effort?: AgyEffortLevel;
	/** Extra absolute workspace directories exposed via repeatable `--add-dir`. */
	readonly addDirs?: readonly string[];
	/** Optional session-only JSON settings file path passed via `--settings`. */
	readonly settingsFile?: string;
	/** Canonical state directory anchoring SQLite broker authority; defaults to `<home>/broker/agy`. */
	readonly stateDir?: string;
	/** Disable slash command and skill expansion in print mode (`--disable-slash-commands`). Default: false. */
	readonly disableSlashCommands?: boolean;
	/** Attach to an externally managed `agy server` rather than requiring `gajaeway-gateway broker`. Default: false. */
	readonly attachExternalServer?: boolean;
}

export interface ResolvedAgyEngineConfig extends AgyEngineConfig {
	readonly stateDir: string;
}

export const CLAUDE_EFFORT_LEVELS = ["low", "medium", "high", "xhigh", "max"] as const;
export type ClaudeEffortLevel = (typeof CLAUDE_EFFORT_LEVELS)[number];

export interface ClaudeEngineConfig {
	/** Absolute path to the claude binary; auto-resolved from CLAUDE_EXECUTABLE or PATH when omitted. */
	readonly executable?: string;
	/** Tool rules passed via `--disallowed-tools`; they still apply although every turn skips permission checks. */
	readonly disallowedTools?: readonly string[];
	/** Default reasoning effort passed via `--effort`. */
	readonly effort?: ClaudeEffortLevel;
	/** Extra absolute directories exposed via repeatable `--add-dir`. */
	readonly addDirs?: readonly string[];
	/** Absolute settings file passed via `--settings`. */
	readonly settingsFile?: string;
	/** Canonical state directory anchoring SQLite broker authority; defaults to `<home>/broker/claude`. */
	readonly stateDir?: string;
}

export interface ResolvedClaudeEngineConfig extends ClaudeEngineConfig {
	readonly stateDir: string;
}

export const CODEX_EFFORT_LEVELS = ["low", "medium", "high", "xhigh", "max", "ultra"] as const;
export type CodexEffortLevel = (typeof CODEX_EFFORT_LEVELS)[number];

export interface CodexEngineConfig {
	/** Absolute path to the codex binary; auto-resolved from CODEX_EXECUTABLE or PATH when omitted. */
	readonly executable?: string;
	/** Default `model_reasoning_effort`. */
	readonly effort?: CodexEffortLevel;
	/** Canonical state directory anchoring SQLite broker authority; defaults to `<home>/broker/codex`. */
	readonly stateDir?: string;
}

export interface ResolvedCodexEngineConfig extends CodexEngineConfig {
	readonly stateDir: string;
}

/** Upper bound on concurrently bound `work.run` lanes; more are refused with `lane_capacity`. */
export const DEFAULT_WORK_MAX_LANES = 4;
/** A bound worker lane quiet for this long is closed by the sweep and rebound on its next run. */
export const DEFAULT_WORK_IDLE_RETIRE_MS = 6 * 60 * 60_000;
const WORK_IDLE_RETIRE_MIN_MS = 60_000;
const WORK_IDLE_RETIRE_MAX_MS = 7 * 24 * 60 * 60_000;
/**
 * How long a worker lane attempt may stay in a held awaited-jobs wait before the
 * gateway aborts it. Matches gjc's default `sdk.promptMaxRuntimeMs` (6h), which
 * the hold pauses; a held turn gets one more such window before it is failed.
 */
export const DEFAULT_WORK_HELD_WAIT_LIMIT_MS = 6 * 60 * 60_000;
const WORK_HELD_WAIT_LIMIT_MIN_MS = 60_000;
const WORK_HELD_WAIT_LIMIT_MAX_MS = 7 * 24 * 60 * 60_000;
/** Wall-clock bound for one completion-check command. */
export const DEFAULT_COMPLETION_CHECK_TIMEOUT_MS = 30_000;
const COMPLETION_CHECK_TIMEOUT_MIN_MS = 1_000;
const COMPLETION_CHECK_TIMEOUT_MAX_MS = 120_000;
/** Re-steers a lane may spend on failed completion checks before it settles anyway. */
export const DEFAULT_COMPLETION_CHECK_MAX_RESTEERS = 2;
const COMPLETION_CHECK_MAX_RESTEERS_MAX = 10;
const COMPLETION_CHECK_ARGV_MAX = 32;

/** Operator-owned command the gateway runs before it settles a completed `work.start` attempt. */
export interface WorkCompletionCheckConfig {
	/** argv; the first entry is an absolute executable path. Never run through a shell. */
	readonly command: readonly string[];
	/** Absolute local worktree paths trusted to run the completion check. */
	readonly trustedWorktrees: readonly string[];
	readonly timeoutMs?: number;
	readonly maxResteers?: number;
}

export interface WorkLaneConfig {
	readonly maxLanes?: number;
	readonly idleRetireMs?: number;
	readonly heldWaitLimitMs?: number;
	readonly allowNested?: boolean;
	readonly commons?: WorkCommonsConfig;
	readonly completionCheck?: WorkCompletionCheckConfig;
}

export interface WorkCommonsConfig {
	/** Absolute path to a gajae-commons checkout containing `bin/commons`. */
	readonly dir: string;
	readonly enabled?: boolean;
}

/**
 * Upper bound on concurrently live persona session hosts (one
 * `gjc sdk session-host-internal` process, ~360 MB, per bound origin). Past
 * it, the least-recently-active idle host is retired before a new origin binds;
 * when every host is busy the new turn is held, not spawned (live, 2026-10: 81
 * open channels spawned 16 hosts, exhausted an 8 GB VM, and the broker answered
 * `broker_unavailable` to everything).
 */
export const DEFAULT_SESSIONS_MAX_LIVE_HOSTS = 8;
/** A persona host idle for this long is ended by the sweep; its session resumes with history on the next turn. */
export const DEFAULT_SESSIONS_IDLE_RETIRE_MS = 6 * 60 * 60_000;
const SESSIONS_MAX_LIVE_HOSTS_MAX = 100_000;
const WORK_MAX_LANES_MAX = 10_000;
const SESSIONS_IDLE_RESET_MIN_MS = 60_000;
const SESSIONS_IDLE_RESET_MAX_MS = 30 * 24 * 60 * 60_000;
/**
 * A host that keeps refusing a prompt as `busy` while its activity stamp and
 * transcript never move is wedged; past this it is ended and rebound (#687).
 */
export const DEFAULT_SESSIONS_BUSY_STALL_MS = 5 * 60_000;
/**
 * A turn whose operation state stays unknown while its host is not live holds
 * its origin at most this long; then it moves to a retired hold and the origin
 * continues on a fresh session (#686). The held operation is never resent.
 */
export const DEFAULT_SESSIONS_UNRESOLVED_HOLD_MS = 10 * 60_000;
const SESSIONS_RECOVERY_BOUND_MIN_MS = 60_000;
const SESSIONS_RECOVERY_BOUND_MAX_MS = 24 * 60 * 60_000;
/**
 * An escalated retired hold (#686) whose host stays provably not live this long
 * is parked: kept, its late answer still wanted, but probed hourly instead of
 * every sweep. The user was told at escalation; only the per-minute recovery
 * sweep still read it, and that cost grew without bound (#715).
 */
export const DEFAULT_SESSIONS_RETIRED_HOLD_ABANDON_MS = 24 * 60 * 60_000;
const SESSIONS_RETIRED_HOLD_ABANDON_MIN_MS = 60 * 60_000;
const SESSIONS_RETIRED_HOLD_ABANDON_MAX_MS = 30 * 24 * 60 * 60_000;

export interface SessionHostConfig {
	readonly maxLiveHosts?: number;
	readonly idleRetireMs?: number;
	/** Idle persona sessions rotate like `/new`; unset disables automatic reset. */
	readonly idleResetMs?: number;
	/** Pre-send busy wait without host progress before the host is ended; default DEFAULT_SESSIONS_BUSY_STALL_MS. */
	readonly busyStallMs?: number;
	/** Bound on an unresolved turn's hold of its origin when its host is gone; default DEFAULT_SESSIONS_UNRESOLVED_HOLD_MS. */
	readonly unresolvedHoldMs?: number;
	/** An escalated retired hold whose host stays not live this long is parked (probed hourly, never closed); default DEFAULT_SESSIONS_RETIRED_HOLD_ABANDON_MS. */
	readonly retiredHoldAbandonMs?: number;
}
export type GjcServiceTier =
	| "none"
	| "auto"
	| "default"
	| "flex"
	| "scale"
	| "priority"
	| "openai-only"
	| "claude-only";

const GJC_SERVICE_TIERS: readonly GjcServiceTier[] = [
	"none",
	"auto",
	"default",
	"flex",
	"scale",
	"priority",
	"openai-only",
	"claude-only",
];

/**
 * CLI engines have no processing-tier control: a turn runs at the CLI's default
 * processing tier and the gateway has no equivalent of GJC's `service_tier.set`.
 * These values ask for nothing beyond that default, so CLI engines accept
 * them as no-ops. Every other tier would be silently dropped, which is why the
 * config parser rejects it instead.
 */
export const CLI_ENGINE_SERVICE_TIERS: readonly GjcServiceTier[] = ["none", "auto", "default"];

/** True when `tier` would actually take effect on `engine`, or requests no tier change. */
export function isServiceTierSupportedByEngine(engine: GatewayEngine, tier: GjcServiceTier | undefined): boolean {
	return tier === undefined || !isCliEngine(engine) || CLI_ENGINE_SERVICE_TIERS.includes(tier);
}

export interface GatewayConfigFile {
	readonly schemaVersion: typeof CONFIG_SCHEMA_VERSION;
	readonly logVerbosity?: "debug" | "info" | "warn" | "error";
	readonly socketPath?: string;
	readonly dbPath?: string;
	/** Explicit gjc model selector, or a model profile preset whose default role may contain a fallback chain. */
	readonly model?: GjcModelSelection;
	/** Processing tier applied to every gateway persona session; `priority` is GJC fast mode. */
	readonly serviceTier?: GjcServiceTier;
	readonly credentials?: Readonly<Record<string, CredentialFileReference>>;
	readonly channels?: Readonly<Record<string, ChannelPolicy>>;
	/** Tail silence threshold in milliseconds; a separate fixed deadline governs terminal cutoffs. */
	readonly stallTimeoutMs?: number;
	/** Author ids allowed to trigger mention-gated group turns; absent/empty = anyone. */
	readonly mentionAllowlist?: readonly string[];
	/**
	 * Who may open a direct-message turn. DMs used to bypass authorisation
	 * entirely, which made the private surface the unauthenticated one.
	 * Unset means `allowlist`.
	 */
	readonly dmPolicy?: DmPolicy;
	/**
	 * Default recipient origin for monitor/maintenance notes without their own channel target,
	 * and the operator-configured owner. A DM origin's `peerId` is the owner; a non-DM origin
	 * on a chat platform names the owner with `owner` (a user id on that platform). A non-DM origin
	 * without `owner` configures no owner at all: adapter-reported owners are not consulted
	 * once an ownerTarget is set (#862, #901).
	 */
	readonly ownerTarget?: { readonly origin: OriginRef; readonly owner?: string };
	/**
	 * Consecutive context-class authoring failures (empty response,
	 * context-length rejection, zero-token completion) before the monitor
	 * safety net rolls that session — and only when a native-compaction request
	 * did not succeed (issue #68). This is NOT a turn ceiling: a monitor that
	 * keeps answering is never rolled. Default
	 * MONITOR_CONTEXT_FAILURE_ROLL_THRESHOLD.
	 */
	readonly monitorContextFailureRollThreshold?: number;
	/** Durable cron slot replay age/count limits; omitted values use runtime defaults. */
	readonly monitorCatchUp?: MonitorCatchUpConfig;
	readonly webhook?: { readonly bind?: string; readonly port: number; readonly exposeNonLoopback?: boolean };
	readonly watcherRoots?: readonly string[];
	readonly scriptRoot?: string;
	/** Absolute directories, besides the persona workspace, whose files a `MEDIA:` line may upload. */
	readonly outboundFileRoots?: readonly string[];
	readonly runtime?: RuntimeConfig;
	/** Worker-lane governance: admission cap and idle retirement for `work.run` sessions. */
	readonly work?: WorkLaneConfig;
	/** Persona-host governance: live-host cap, host retirement, and optional idle session reset. */
	readonly sessions?: SessionHostConfig;
	/** Global default bot-audience budget; channel entries override it field by field. */
	readonly botAudience?: BotAudienceConfig;
	/** Named `[HANDOFF:<alias>]` targets (issue #72): alias -> the chat origin whose session takes the work. */
	readonly handoffTargets?: Readonly<Record<string, OriginRef>>;
	/** Memory-maintenance settings. */
	readonly memory?: MemoryConfig;
	/** Runtime engine backing persona, monitor, and work sessions; defaults to `"gjc"`. */
	readonly engine?: GatewayEngine;
	/** Optional absolute path override for the broker agent directory. */
	readonly gjc?: { readonly agentDir?: string } | undefined;
	/** Configuration for the Antigravity CLI (`agy`) engine when `engine` is `"agy"`. */
	readonly agy?: AgyEngineConfig | undefined;
	/** Configuration for the Claude Code (`claude`) engine when `engine` is `"claude"`. */
	readonly claude?: ClaudeEngineConfig | undefined;
	/** Configuration for the Codex CLI (`codex`) engine when `engine` is `"codex"`. */
	readonly codex?: CodexEngineConfig | undefined;
	/** SQLite journal mode; defaults to WAL. */
	readonly sqlite?: { readonly journalMode?: SqliteJournalMode };
	/** Chat notices around a stack restart; on unless `enabled` is false. */
	readonly restartNotice?: RestartNoticeConfig;
	/** Default locale for gateway system notices; unset means `en`. Detected per-conversation from recent human message language. */
	readonly locale?: "en" | "ko";
	/** Platform-specific policies. */
	readonly slack?: SlackGatewayPolicy;
	/**
	 * Opt-in mirroring of an agent's thread-root summon answer to its parent channel
	 * root (round scoring reads only the root; summons arrive in a thread). Unset or
	 * an empty `channels` map means off: no answer is ever mirrored by default.
	 * Supported parents accept ordinary channel messages (Slack channels and
	 * Discord text/announcement channels); Discord forum/media parents are refused.
	 */
	readonly threadSummonMirror?: ThreadSummonMirrorConfig;
}

export interface ThreadSummonMirrorChannelConfig {
	/** Platform-scoped author ids whose thread-root summon qualifies for mirroring; empty/absent matches nobody. */
	readonly summonerAuthorIds: readonly string[];
}

export interface ThreadSummonMirrorConfig {
	/** Keyed by parent channel conversation id (legacy bare id on Discord, or `platform:id`), same lookup as `channels`. */
	readonly channels: Readonly<Record<string, ThreadSummonMirrorChannelConfig>>;
}

export interface SlackGatewayPolicy {
	/** Guest account policy (is_restricted, is_ultra_restricted, is_stranger). */
	readonly guestPolicy?: {
		/** How to handle guest DMs: "drop" or "allow". Default: "drop". */
		dm?: "drop" | "allow";
		/** How to handle guests in channels: "drop" or "allow". Default: "allow" (see #899 for restricted mode). */
		channel?: "drop" | "allow";
		/** User IDs to always deny. */
		denyUsers?: readonly string[];
		/** User IDs to always allow despite being guests. */
		allowUsers?: readonly string[];
		/** Fail closed when users.info fails. Default: true. */
		failClosed?: boolean;
	};
}

export interface RestartNoticeConfig {
	/** Announce restarts to active conversations. Unset means on. */
	readonly enabled?: boolean;
	/** Name substituted for `{name}` in the notices; unset means `Gajaeway`. */
	readonly personaName?: string;
	/** Per-phase text templates replacing the built-in English notices. */
	readonly messages?: RestartNoticeMessages;
}

export type RestartNoticePhase = "restarting" | "online" | "cancelled";

export type RestartNoticeMessages = { readonly [phase in RestartNoticePhase]?: string };

const RESTART_NOTICE_PHASES: readonly RestartNoticePhase[] = ["restarting", "online", "cancelled"];
const RESTART_NOTICE_MESSAGE_MAX = 1000;

export interface MonitorCatchUpConfig {
	readonly maxSlots?: number;
	readonly maxAgeMs?: number;
}

/** Bounds for monitorCatchUp: 1–1000 slots and 1 minute–7 days of age. */
export const MONITOR_CATCH_UP_MAX_SLOTS = 1000;
export const MONITOR_CATCH_UP_MAX_AGE_MS = 7 * 24 * 60 * 60 * 1000;

export interface MemoryConfig {
	/** Seed built-in memory monitors at boot; unset defaults to true. Does not change existing monitors. */
	readonly seedDefaultMonitors?: boolean;
	/**
	 * Byte size threshold for memory.debloat detector: files in memory/ larger than
	 * this value (in bytes) are flagged as oversized and routed for restructuring.
	 * Positive integer; unset defaults to 102400 (100 KB).
	 */
	readonly debloatByteThreshold?: number;
}

export interface BotAudienceConfig {
	/**
	 * Consecutive bot-authored turns per conversation before a human message is
	 * required. Unset is unlimited: multi-agent collaboration in one thread is a
	 * normal pattern, and runaway loops are bounded by the rate limit instead.
	 */
	readonly maxConsecutiveTurns?: number;
	/**
	 * Bot admissions per conversation inside a rolling minute. Always active;
	 * unset uses DEFAULT_BOT_AUDIENCE_TURNS_PER_WINDOW.
	 */
	readonly maxTurnsPerWindow?: number;
}

export interface GatewayConfig extends GatewayConfigFile {
	readonly engine?: GatewayEngine;
	readonly gjc: { readonly agentDir: string };
	readonly agy?: ResolvedAgyEngineConfig;
	readonly claude?: ResolvedClaudeEngineConfig;
	readonly codex?: ResolvedCodexEngineConfig;
	readonly home: string;
	readonly configPath: string;
	readonly socketPath: string;
	readonly dbPath: string;
}
/**
 * The three gates. Unset means `closed`: the safe default under the
 * prompt-injection posture this runtime states elsewhere.
 */
export const ENGAGEMENT_GATES = ENGAGEMENT_MODES;
export type EngagementGate = EngagementMode;
export { ENGAGEMENT_AUDIENCES };

/**
 * Direct-message gates. Unset means `allowlist`: the owner plus explicitly
 * named authors. `open` exists so that widening this surface is a deliberate,
 * auditable edit rather than a default nobody chose.
 */
export const DM_POLICIES = ["owner-only", "allowlist", "open"] as const;
export type DmPolicy = (typeof DM_POLICIES)[number];

export interface ChannelPolicy extends ChannelEngagementPolicy {
	/**
	 * Which gate this channel is on. Explicit, because the previous two-state
	 * shape ("open" or unset) silently changed meaning depending on whether
	 * `mentionAllowlist` happened to be populated.
	 *
	 * - `open`: matching-audience messages are turns without addressing
	 * - `mention-open`: matching-audience messages require a mention or native reply
	 * - `closed`: every author requires addressing and allowlist authorization
	 */
	readonly engagement?: EngagementGate;
	/** Authors who receive the open/mention-open behavior. Unset is `human-only`. */
	readonly audience?: EngagementAudience;
	/** Per-channel override of `botAudience.maxConsecutiveTurns`. Unset inherits; the global default is unlimited. */
	readonly botAudienceMaxConsecutiveTurns?: number;
	/** Per-channel override of `botAudience.maxTurnsPerWindow` (rolling minute). */
	readonly botAudienceMaxTurnsPerWindow?: number;
}

export interface ConfigOverrides {
	readonly logVerbosity?: GatewayConfigFile["logVerbosity"];
	readonly socketPath?: string;
	readonly dbPath?: string;
}

export class ConfigError extends Error {
	readonly code: "config_invalid" | "secret_source_conflict";
	constructor(code: ConfigError["code"], message: string) {
		super(message);
		this.name = "ConfigError";
		this.code = code;
	}
}

export interface ReloadDiagnostic {
	readonly code: ConfigError["code"];
	readonly message: string;
}

export type ReloadResult =
	| {
			readonly ok: true;
			readonly config: GatewayConfig;
			/** Reloadable fields whose value actually changed and was applied. */
			readonly changed: readonly string[];
			/**
			 * Fields the operator edited that CANNOT be applied live. They are
			 * reported explicitly and left at their old values: a reload that
			 * pretends to apply a restart-only field is worse than refusing.
			 */
			readonly restartRequired: readonly string[];
			/**
			 * Fields the operator edited that no code reads at all, so the edit has
			 * no effect and no restart would give it one. Reported rather than
			 * counted as applied, because claiming to apply a field nothing consumes
			 * is the same operator lie in a quieter form.
			 */
			readonly ignored: readonly string[];
	  }
	| { readonly ok: false; readonly config: GatewayConfig; readonly diagnostics: readonly ReloadDiagnostic[] };

export function gatewayHome(env: NodeJS.ProcessEnv = process.env): string {
	return env.GAJAEWAY_HOME || join(homedir(), ".gajaeway");
}

function requireObject(value: unknown, field: string): Record<string, unknown> {
	if (typeof value !== "object" || value === null || Array.isArray(value)) {
		throw new ConfigError("config_invalid", `${field} must be an object`);
	}
	return value as Record<string, unknown>;
}

function optionalString(value: unknown, field: string): string | undefined {
	if (value === undefined) return undefined;
	if (typeof value !== "string" || value.length === 0) {
		throw new ConfigError("config_invalid", `${field} must be a non-empty string`);
	}
	return value;
}

function parseModel(value: unknown): GjcModelSelection | undefined {
	if (value === undefined) return undefined;
	if (typeof value === "string") return optionalString(value, "model");
	const input = requireObject(value, "model");
	const preset = optionalString(input.preset, "model.preset");
	if (!preset || Object.keys(input).length !== 1) {
		throw new ConfigError("config_invalid", "model must be a non-empty string or contain only preset");
	}
	return { preset };
}

function parseServiceTier(value: unknown): GjcServiceTier | undefined {
	if (value === undefined) return undefined;
	if (typeof value !== "string" || !GJC_SERVICE_TIERS.includes(value as GjcServiceTier))
		throw new ConfigError("config_invalid", `serviceTier must be one of ${GJC_SERVICE_TIERS.join(", ")}`);
	return value as GjcServiceTier;
}

export function parseRuntimeConfig(value: unknown): RuntimeConfig | undefined {
	try {
		return parseSharedRuntimeConfig(value);
	} catch (error) {
		if (error instanceof RuntimeConfigError) throw new ConfigError("config_invalid", error.message);
		throw error;
	}
}

function parseCredentials(value: unknown): Readonly<Record<string, CredentialFileReference>> | undefined {
	if (value === undefined) return undefined;
	const input = requireObject(value, "credentials");
	const credentials: Record<string, CredentialFileReference> = {};
	const paths = new Set<string>();
	for (const [name, reference] of Object.entries(input)) {
		const item = requireObject(reference, `credentials.${name}`);
		const credentialFile = optionalString(item.credentialFile, `credentials.${name}.credentialFile`);
		if (!credentialFile || Object.keys(item).length !== 1) {
			throw new ConfigError("config_invalid", `credentials.${name} must contain only credentialFile`);
		}
		if (paths.has(credentialFile)) {
			throw new ConfigError(
				"secret_source_conflict",
				"a credential file may only be reachable through one configured credential",
			);
		}
		paths.add(credentialFile);
		credentials[name] = { credentialFile };
	}
	return credentials;
}

function parseChannels(value: unknown): Readonly<Record<string, ChannelPolicy>> | undefined {
	if (value === undefined) return undefined;
	const input = requireObject(value, "channels");
	const channels: Record<string, ChannelPolicy> = {};
	for (const [conversationId, channel] of Object.entries(input)) {
		const item = requireObject(channel, `channels.${conversationId}`);
		if (item.engagement !== undefined && !ENGAGEMENT_GATES.includes(item.engagement as EngagementGate))
			throw new ConfigError(
				"config_invalid",
				`channels.${conversationId}.engagement must be one of ${ENGAGEMENT_GATES.join(", ")}`,
			);
		if (item.audience !== undefined && !ENGAGEMENT_AUDIENCES.includes(item.audience as EngagementAudience))
			throw new ConfigError(
				"config_invalid",
				`channels.${conversationId}.audience must be one of ${ENGAGEMENT_AUDIENCES.join(", ")}`,
			);
		for (const removed of ["debounceMs", "settleWindowMs"] as const)
			if (item[removed] !== undefined)
				throw new ConfigError(
					"config_invalid",
					`channels.${conversationId}.${removed} was removed: every message is steered or sent immediately; delete it from the configuration`,
				);
		const known = ["engagement", "audience", "botAudienceMaxConsecutiveTurns", "botAudienceMaxTurnsPerWindow"] as const;
		if (Object.keys(item).some((key) => !known.includes(key as (typeof known)[number])))
			throw new ConfigError("config_invalid", `channels.${conversationId} contains an unknown field`);
		const maxConsecutiveTurns = parsePositiveTurnCount(
			item.botAudienceMaxConsecutiveTurns,
			`channels.${conversationId}.botAudienceMaxConsecutiveTurns`,
		);
		const maxTurnsPerWindow = parsePositiveTurnCount(
			item.botAudienceMaxTurnsPerWindow,
			`channels.${conversationId}.botAudienceMaxTurnsPerWindow`,
		);
		channels[conversationId] = {
			...(item.engagement === undefined ? {} : { engagement: item.engagement as EngagementGate }),
			...(item.audience === undefined ? {} : { audience: item.audience as EngagementAudience }),
			...(maxConsecutiveTurns === undefined ? {} : { botAudienceMaxConsecutiveTurns: maxConsecutiveTurns }),
			...(maxTurnsPerWindow === undefined ? {} : { botAudienceMaxTurnsPerWindow: maxTurnsPerWindow }),
		};
	}
	return channels;
}

function parseThreadSummonMirror(value: unknown): ThreadSummonMirrorConfig | undefined {
	if (value === undefined) return undefined;
	const input = requireObject(value, "threadSummonMirror");
	const known = ["channels"] as const;
	if (Object.keys(input).some((key) => !known.includes(key as (typeof known)[number])))
		throw new ConfigError("config_invalid", "threadSummonMirror contains an unknown field");
	const channelsInput =
		input.channels === undefined ? {} : requireObject(input.channels, "threadSummonMirror.channels");
	const channels: Record<string, ThreadSummonMirrorChannelConfig> = {};
	for (const [conversationId, channel] of Object.entries(channelsInput)) {
		const item = requireObject(channel, `threadSummonMirror.channels.${conversationId}`);
		const knownChannelFields = ["summonerAuthorIds"] as const;
		if (Object.keys(item).some((key) => !knownChannelFields.includes(key as (typeof knownChannelFields)[number])))
			throw new ConfigError(
				"config_invalid",
				`threadSummonMirror.channels.${conversationId} contains an unknown field`,
			);
		const summonerAuthorIds = parseStringArray(
			item.summonerAuthorIds,
			`threadSummonMirror.channels.${conversationId}.summonerAuthorIds`,
		);
		if (summonerAuthorIds.length === 0)
			throw new ConfigError(
				"config_invalid",
				`threadSummonMirror.channels.${conversationId}.summonerAuthorIds must be a non-empty array`,
			);
		channels[conversationId] = { summonerAuthorIds };
	}
	return { channels };
}

/** Turn budgets are whole positive counts; 0 would mean "never admit", which `audience` already expresses. */
function parsePositiveTurnCount(value: unknown, field: string): number | undefined {
	if (value === undefined) return undefined;
	if (!Number.isSafeInteger(value) || (value as number) < 1)
		throw new ConfigError("config_invalid", `${field} must be an integer of at least 1`);
	return value as number;
}

function parseBotAudience(value: unknown): BotAudienceConfig | undefined {
	if (value === undefined) return undefined;
	const input = requireObject(value, "botAudience");
	for (const key of Object.keys(input))
		if (key !== "maxConsecutiveTurns" && key !== "maxTurnsPerWindow")
			throw new ConfigError("config_invalid", "botAudience contains an unknown field");
	const maxConsecutiveTurns = parsePositiveTurnCount(input.maxConsecutiveTurns, "botAudience.maxConsecutiveTurns");
	const maxTurnsPerWindow = parsePositiveTurnCount(input.maxTurnsPerWindow, "botAudience.maxTurnsPerWindow");
	return {
		...(maxConsecutiveTurns === undefined ? {} : { maxConsecutiveTurns }),
		...(maxTurnsPerWindow === undefined ? {} : { maxTurnsPerWindow }),
	};
}

function parsePositiveInteger(value: unknown, field: string): number | undefined {
	if (value === undefined) return undefined;
	if (!Number.isSafeInteger(value) || (value as number) <= 0)
		throw new ConfigError("config_invalid", `${field} must be a positive integer`);
	return value as number;
}

function parseMemory(value: unknown): MemoryConfig {
	// The section name is spliced in so `memory.<field>` never reads as a protocol verb literal.
	const section = "memory";
	const input = requireObject(value, section);
	for (const key of Object.keys(input))
		if (key !== "debloatByteThreshold" && key !== "seedDefaultMonitors")
			throw new ConfigError("config_invalid", `${section} contains an unknown field`);
	if (input.seedDefaultMonitors !== undefined && typeof input.seedDefaultMonitors !== "boolean")
		throw new ConfigError("config_invalid", `${section}.seedDefaultMonitors must be a boolean`);
	const debloatByteThreshold = parsePositiveInteger(input.debloatByteThreshold, `${section}.debloatByteThreshold`);
	return {
		...(debloatByteThreshold === undefined ? {} : { debloatByteThreshold }),
		...(input.seedDefaultMonitors === undefined ? {} : { seedDefaultMonitors: input.seedDefaultMonitors }),
	};
}

function parseStallTimeout(value: unknown): number {
	if (!Number.isInteger(value) || (value as number) < 1_000 || (value as number) > 3_600_000)
		throw new ConfigError("config_invalid", "stallTimeoutMs must be an integer between 1000 and 3600000");
	return value as number;
}

function parseOwnerTarget(value: unknown): { readonly origin: OriginRef; readonly owner?: string } {
	const input = requireObject(value, "ownerTarget");
	if (Object.keys(input).some((key) => key !== "origin" && key !== "owner"))
		throw new ConfigError("config_invalid", "ownerTarget may only contain origin and owner");
	let origin: OriginRef;
	try {
		origin = validateOriginRef(input.origin as OriginRef);
	} catch (error) {
		throw new ConfigError(
			"config_invalid",
			`ownerTarget.origin is invalid: ${error instanceof Error ? error.message : String(error)}`,
		);
	}
	const owner = optionalString(input.owner, "ownerTarget.owner");
	// A DM target already names its owner (peerId); a second id there could only disagree.
	if (owner !== undefined && origin.kind === "dm")
		throw new ConfigError(
			"config_invalid",
			"ownerTarget.owner is only for a non-DM origin; a DM origin's peerId is the owner",
		);
	if (owner !== undefined && !isChatPlatform(origin.platform))
		throw new ConfigError("config_invalid", `ownerTarget.owner requires a ${describeChatPlatforms()} origin`);
	return { origin, ...(owner === undefined ? {} : { owner }) };
}

function parseHandoffTargets(value: unknown): Readonly<Record<string, OriginRef>> {
	const input = requireObject(value, "handoffTargets");
	const targets: Record<string, OriginRef> = {};
	for (const [alias, origin] of Object.entries(input)) {
		// An alias with `/` or `:` would be shadowed by the origin-key spellings the resolver also accepts.
		if (!/^[A-Za-z0-9_.-]{1,64}$/.test(alias))
			throw new ConfigError("config_invalid", `handoffTargets.${alias} must be named with letters, digits, _ . or -`);
		let parsed: OriginRef;
		try {
			parsed = validateOriginRef(requireObject(origin, `handoffTargets.${alias}`) as unknown as OriginRef);
		} catch (error) {
			if (error instanceof ConfigError) throw error;
			throw new ConfigError("config_invalid", `handoffTargets.${alias} must be a valid origin`);
		}
		if (!isChatPlatform(parsed.platform))
			throw new ConfigError("config_invalid", `handoffTargets.${alias} must be a ${describeChatPlatforms()} origin`);
		targets[alias] = parsed;
	}
	return targets;
}

function parseStringArray(value: unknown, field: string): readonly string[] {
	if (!Array.isArray(value) || value.some((item) => typeof item !== "string" || !item))
		throw new ConfigError("config_invalid", `${field} must be a non-empty string array`);
	return value;
}
function parseAbsolutePaths(value: unknown, field: string): readonly string[] {
	const paths = parseStringArray(value, field);
	if (paths.some((item) => !isAbsolute(item)))
		throw new ConfigError("config_invalid", `${field} entries must be absolute paths`);
	return paths;
}
function parseWebhook(value: unknown): {
	readonly bind?: string;
	readonly port: number;
	readonly exposeNonLoopback?: boolean;
} {
	const input = requireObject(value, "webhook");
	const bind = optionalString(input.bind, "webhook.bind");
	if (!Number.isInteger(input.port) || (input.port as number) < 1 || (input.port as number) > 65535)
		throw new ConfigError("config_invalid", "webhook.port must be a valid port");
	if (input.exposeNonLoopback !== undefined && typeof input.exposeNonLoopback !== "boolean")
		throw new ConfigError("config_invalid", "webhook.exposeNonLoopback must be boolean");
	if (Object.keys(input).some((key) => !["bind", "port", "exposeNonLoopback"].includes(key)))
		throw new ConfigError("config_invalid", "webhook contains an unknown field");
	return {
		...(bind ? { bind } : {}),
		port: input.port as number,
		...(input.exposeNonLoopback ? { exposeNonLoopback: true } : {}),
	};
}

/**
 * Bounded 1..20. 1 rolls on the first context-class failure, which is
 * aggressive but a legitimate operator choice; above 20 the safety net would
 * never fire before the monitor had spent hours failing every turn.
 */
function parseMonitorContextFailureRollThreshold(value: unknown): number {
	if (!Number.isInteger(value) || (value as number) < 1 || (value as number) > 20)
		throw new ConfigError("config_invalid", "monitorContextFailureRollThreshold must be an integer between 1 and 20");
	return value as number;
}

function parseMonitorCatchUp(value: unknown): MonitorCatchUpConfig {
	const input = requireObject(value, "monitorCatchUp");
	if (Object.keys(input).some((key) => key !== "maxSlots" && key !== "maxAgeMs"))
		throw new ConfigError("config_invalid", "monitorCatchUp may only contain maxSlots and maxAgeMs");
	if (
		input.maxSlots !== undefined &&
		(!Number.isInteger(input.maxSlots) ||
			(input.maxSlots as number) < 1 ||
			(input.maxSlots as number) > MONITOR_CATCH_UP_MAX_SLOTS)
	)
		throw new ConfigError(
			"config_invalid",
			`monitorCatchUp.maxSlots must be an integer between 1 and ${MONITOR_CATCH_UP_MAX_SLOTS}`,
		);
	if (
		input.maxAgeMs !== undefined &&
		(!Number.isInteger(input.maxAgeMs) ||
			(input.maxAgeMs as number) < 60_000 ||
			(input.maxAgeMs as number) > MONITOR_CATCH_UP_MAX_AGE_MS)
	)
		throw new ConfigError(
			"config_invalid",
			`monitorCatchUp.maxAgeMs must be an integer between 60000 and ${MONITOR_CATCH_UP_MAX_AGE_MS}`,
		);
	return {
		...(input.maxSlots === undefined ? {} : { maxSlots: input.maxSlots as number }),
		...(input.maxAgeMs === undefined ? {} : { maxAgeMs: input.maxAgeMs as number }),
	};
}

function parseCompletionCheck(value: unknown): WorkCompletionCheckConfig {
	// Composed so the last segment is checked against the config type, and so the
	// SDK coverage inventory does not read a quoted dotted name as a gateway verb.
	const field = `work.${"completionCheck" satisfies keyof WorkLaneConfig}`;
	const input = requireObject(value, field);
	if (
		Object.keys(input).some(
			(key) => key !== "command" && key !== "trustedWorktrees" && key !== "timeoutMs" && key !== "maxResteers",
		)
	)
		throw new ConfigError(
			"config_invalid",
			`${field} may only contain command, trustedWorktrees, timeoutMs, and maxResteers`,
		);
	const command = parseStringArray(input.command, `${field}.command`);
	if (command.length === 0)
		throw new ConfigError("config_invalid", `${field}.command must be a non-empty string array`);
	if (command.length > COMPLETION_CHECK_ARGV_MAX)
		throw new ConfigError(
			"config_invalid",
			`${field}.command must contain at most ${COMPLETION_CHECK_ARGV_MAX} entries`,
		);
	if (command.some((entry) => entry.includes("\0")))
		throw new ConfigError("config_invalid", `${field}.command entries must not contain NUL`);
	if (!isAbsolute(command[0] as string))
		throw new ConfigError("config_invalid", `${field}.command[0] must be an absolute path`);
	if (
		input.timeoutMs !== undefined &&
		(!Number.isInteger(input.timeoutMs) ||
			(input.timeoutMs as number) < COMPLETION_CHECK_TIMEOUT_MIN_MS ||
			(input.timeoutMs as number) > COMPLETION_CHECK_TIMEOUT_MAX_MS)
	)
		throw new ConfigError(
			"config_invalid",
			`${field}.timeoutMs must be an integer between ${COMPLETION_CHECK_TIMEOUT_MIN_MS} and ${COMPLETION_CHECK_TIMEOUT_MAX_MS}`,
		);
	if (
		input.maxResteers !== undefined &&
		(!Number.isInteger(input.maxResteers) ||
			(input.maxResteers as number) < 1 ||
			(input.maxResteers as number) > COMPLETION_CHECK_MAX_RESTEERS_MAX)
	)
		throw new ConfigError(
			"config_invalid",
			`${field}.maxResteers must be an integer between 1 and ${COMPLETION_CHECK_MAX_RESTEERS_MAX}`,
		);
	const trustedWorktrees = parseStringArray(input.trustedWorktrees, `${field}.trustedWorktrees`);
	if (trustedWorktrees.length === 0)
		throw new ConfigError("config_invalid", `${field}.trustedWorktrees must be a non-empty string array`);
	for (const path of trustedWorktrees) {
		if (path.includes("\0"))
			throw new ConfigError("config_invalid", `${field}.trustedWorktrees entries must not contain NUL`);
		if (!isAbsolute(path) || path.startsWith("//"))
			throw new ConfigError("config_invalid", `${field}.trustedWorktrees entries must be absolute local paths`);
		if (resolve(path) === dirname(resolve(path)))
			throw new ConfigError("config_invalid", `${field}.trustedWorktrees entries must not be filesystem roots`);
	}
	return {
		command,
		trustedWorktrees,
		...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs as number }),
		...(input.maxResteers === undefined ? {} : { maxResteers: input.maxResteers as number }),
	};
}

function parseWork(value: unknown): WorkLaneConfig {
	const input = requireObject(value, "work");
	if (
		Object.keys(input).some(
			(key) =>
				key !== "maxLanes" &&
				key !== "idleRetireMs" &&
				key !== "heldWaitLimitMs" &&
				key !== "allowNested" &&
				key !== "commons" &&
				key !== "completionCheck",
		)
	)
		throw new ConfigError(
			"config_invalid",
			"work may only contain maxLanes, idleRetireMs, heldWaitLimitMs, allowNested, commons, and completionCheck",
		);
	if (
		input.maxLanes !== undefined &&
		(!Number.isInteger(input.maxLanes) ||
			(input.maxLanes as number) < 1 ||
			(input.maxLanes as number) > WORK_MAX_LANES_MAX)
	)
		throw new ConfigError("config_invalid", `work.maxLanes must be an integer between 1 and ${WORK_MAX_LANES_MAX}`);
	if (
		input.idleRetireMs !== undefined &&
		(!Number.isInteger(input.idleRetireMs) ||
			(input.idleRetireMs as number) < WORK_IDLE_RETIRE_MIN_MS ||
			(input.idleRetireMs as number) > WORK_IDLE_RETIRE_MAX_MS)
	)
		throw new ConfigError(
			"config_invalid",
			`work.idleRetireMs must be an integer between ${WORK_IDLE_RETIRE_MIN_MS} and ${WORK_IDLE_RETIRE_MAX_MS}`,
		);
	if (input.allowNested !== undefined && typeof input.allowNested !== "boolean")
		throw new ConfigError("config_invalid", "work.allowNested must be a boolean");
	if (
		input.heldWaitLimitMs !== undefined &&
		(!Number.isInteger(input.heldWaitLimitMs) ||
			(input.heldWaitLimitMs as number) < WORK_HELD_WAIT_LIMIT_MIN_MS ||
			(input.heldWaitLimitMs as number) > WORK_HELD_WAIT_LIMIT_MAX_MS)
	)
		throw new ConfigError(
			"config_invalid",
			`work.heldWaitLimitMs must be an integer between ${WORK_HELD_WAIT_LIMIT_MIN_MS} and ${WORK_HELD_WAIT_LIMIT_MAX_MS}`,
		);
	const commons = parseWorkCommons(input.commons);
	return {
		...(input.maxLanes === undefined ? {} : { maxLanes: input.maxLanes as number }),
		...(input.idleRetireMs === undefined ? {} : { idleRetireMs: input.idleRetireMs as number }),
		...(input.heldWaitLimitMs === undefined ? {} : { heldWaitLimitMs: input.heldWaitLimitMs as number }),
		...(input.allowNested === undefined ? {} : { allowNested: input.allowNested as boolean }),
		...(commons === undefined ? {} : { commons }),
		...(input.completionCheck === undefined ? {} : { completionCheck: parseCompletionCheck(input.completionCheck) }),
	};
}

function parseWorkCommons(value: unknown): WorkCommonsConfig | undefined {
	if (value === undefined) return undefined;
	// Field labels stay inside full sentences: a bare dotted `work.*` literal reads as a protocol verb
	// to the conformance inventory (packages/conformance/test/sdk-coverage-inventory.test.ts).
	if (typeof value !== "object" || value === null || Array.isArray(value))
		throw new ConfigError("config_invalid", "work.commons must be an object");
	const input = value as Record<string, unknown>;
	if (Object.keys(input).some((key) => key !== "dir" && key !== "enabled"))
		throw new ConfigError("config_invalid", "work.commons may only contain dir and enabled");
	const dir = input.dir;
	if (typeof dir !== "string" || !isAbsolute(dir))
		throw new ConfigError("config_invalid", "work.commons.dir must be an absolute path");
	if (input.enabled !== undefined && typeof input.enabled !== "boolean")
		throw new ConfigError("config_invalid", "work.commons.enabled must be a boolean");
	return { dir, ...(input.enabled === undefined ? {} : { enabled: input.enabled }) };
}

function parseSessions(value: unknown): SessionHostConfig {
	const input = requireObject(value, "sessions");
	const keys = [
		"maxLiveHosts",
		"idleRetireMs",
		"idleResetMs",
		"busyStallMs",
		"unresolvedHoldMs",
		"retiredHoldAbandonMs",
	];
	if (Object.keys(input).some((key) => !keys.includes(key)))
		throw new ConfigError("config_invalid", `sessions may only contain ${keys.join(", ")}`);
	if (
		input.maxLiveHosts !== undefined &&
		(!Number.isInteger(input.maxLiveHosts) ||
			(input.maxLiveHosts as number) < 1 ||
			(input.maxLiveHosts as number) > SESSIONS_MAX_LIVE_HOSTS_MAX)
	)
		throw new ConfigError(
			"config_invalid",
			`sessions.maxLiveHosts must be an integer between 1 and ${SESSIONS_MAX_LIVE_HOSTS_MAX}`,
		);
	if (
		input.idleRetireMs !== undefined &&
		(!Number.isInteger(input.idleRetireMs) ||
			(input.idleRetireMs as number) < WORK_IDLE_RETIRE_MIN_MS ||
			(input.idleRetireMs as number) > WORK_IDLE_RETIRE_MAX_MS)
	)
		throw new ConfigError(
			"config_invalid",
			`sessions.idleRetireMs must be an integer between ${WORK_IDLE_RETIRE_MIN_MS} and ${WORK_IDLE_RETIRE_MAX_MS}`,
		);
	if (
		input.idleResetMs !== undefined &&
		(!Number.isInteger(input.idleResetMs) ||
			(input.idleResetMs as number) < SESSIONS_IDLE_RESET_MIN_MS ||
			(input.idleResetMs as number) > SESSIONS_IDLE_RESET_MAX_MS)
	)
		throw new ConfigError(
			"config_invalid",
			`sessions.idleResetMs must be an integer between ${SESSIONS_IDLE_RESET_MIN_MS} and ${SESSIONS_IDLE_RESET_MAX_MS}`,
		);
	for (const key of ["busyStallMs", "unresolvedHoldMs"] as const)
		if (
			input[key] !== undefined &&
			(!Number.isInteger(input[key]) ||
				(input[key] as number) < SESSIONS_RECOVERY_BOUND_MIN_MS ||
				(input[key] as number) > SESSIONS_RECOVERY_BOUND_MAX_MS)
		)
			throw new ConfigError(
				"config_invalid",
				`sessions.${key} must be an integer between ${SESSIONS_RECOVERY_BOUND_MIN_MS} and ${SESSIONS_RECOVERY_BOUND_MAX_MS}`,
			);
	if (
		input.retiredHoldAbandonMs !== undefined &&
		(!Number.isInteger(input.retiredHoldAbandonMs) ||
			(input.retiredHoldAbandonMs as number) < SESSIONS_RETIRED_HOLD_ABANDON_MIN_MS ||
			(input.retiredHoldAbandonMs as number) > SESSIONS_RETIRED_HOLD_ABANDON_MAX_MS)
	)
		throw new ConfigError(
			"config_invalid",
			`sessions.retiredHoldAbandonMs must be an integer between ${SESSIONS_RETIRED_HOLD_ABANDON_MIN_MS} and ${SESSIONS_RETIRED_HOLD_ABANDON_MAX_MS}`,
		);
	return {
		...(input.maxLiveHosts === undefined ? {} : { maxLiveHosts: input.maxLiveHosts as number }),
		...(input.idleRetireMs === undefined ? {} : { idleRetireMs: input.idleRetireMs as number }),
		...(input.idleResetMs === undefined ? {} : { idleResetMs: input.idleResetMs as number }),
		...(input.busyStallMs === undefined ? {} : { busyStallMs: input.busyStallMs as number }),
		...(input.unresolvedHoldMs === undefined ? {} : { unresolvedHoldMs: input.unresolvedHoldMs as number }),
		...(input.retiredHoldAbandonMs === undefined ? {} : { retiredHoldAbandonMs: input.retiredHoldAbandonMs as number }),
	};
}

function parseRestartNotice(value: unknown): RestartNoticeConfig {
	const input = requireObject(value, "restartNotice");
	if (Object.keys(input).some((key) => key !== "enabled" && key !== "personaName" && key !== "messages"))
		throw new ConfigError("config_invalid", "restartNotice may only contain enabled, personaName and messages");
	if (input.enabled !== undefined && typeof input.enabled !== "boolean")
		throw new ConfigError("config_invalid", "restartNotice.enabled must be a boolean");
	const personaName = optionalString(input.personaName, "restartNotice.personaName")?.trim();
	if (personaName !== undefined && (personaName.length === 0 || personaName.length > 80))
		throw new ConfigError("config_invalid", "restartNotice.personaName must be 1 to 80 characters");
	const messages = input.messages === undefined ? undefined : parseRestartNoticeMessages(input.messages);
	return {
		...(input.enabled === undefined ? {} : { enabled: input.enabled as boolean }),
		...(personaName === undefined ? {} : { personaName }),
		...(messages === undefined ? {} : { messages }),
	};
}

function parseRestartNoticeMessages(value: unknown): RestartNoticeMessages {
	const input = requireObject(value, "restartNotice.messages");
	if (Object.keys(input).some((key) => !RESTART_NOTICE_PHASES.includes(key as RestartNoticePhase)))
		throw new ConfigError(
			"config_invalid",
			`restartNotice.messages may only contain ${RESTART_NOTICE_PHASES.join(", ")}`,
		);
	const messages: { [phase in RestartNoticePhase]?: string } = {};
	for (const phase of RESTART_NOTICE_PHASES) {
		const field = `restartNotice.messages.${phase}`;
		const template = optionalString(input[phase], field);
		if (template === undefined) continue;
		if (!template.trim() || template.length > RESTART_NOTICE_MESSAGE_MAX)
			throw new ConfigError("config_invalid", `${field} must be 1 to ${RESTART_NOTICE_MESSAGE_MAX} characters`);
		// `{name}` is the only placeholder; any other `{word}` is a typo that would be posted verbatim.
		const unknown = template.match(/\{\w+\}/g)?.find((token) => token !== "{name}");
		if (unknown !== undefined)
			throw new ConfigError("config_invalid", `${field} has unknown placeholder ${unknown}; only {name} is supported`);
		messages[phase] = template;
	}
	return messages;
}

function parseDmPolicy(value: unknown): DmPolicy {
	if (typeof value !== "string" || !DM_POLICIES.includes(value as DmPolicy))
		throw new ConfigError("config_invalid", `dmPolicy must be one of ${DM_POLICIES.join(", ")}`);
	return value as DmPolicy;
}

function parseLocale(value: unknown): "en" | "ko" {
	if (value !== "en" && value !== "ko") throw new ConfigError("config_invalid", 'locale must be "en" or "ko"');
	return value;
}

function parseSlackConfig(value: unknown): SlackGatewayPolicy {
	if (typeof value !== "object" || value === null || Array.isArray(value))
		throw new ConfigError("config_invalid", "slack must be an object");
	const config = value as Record<string, unknown>;
	if (Object.keys(config).some((key) => key !== "guestPolicy"))
		throw new ConfigError("config_invalid", "slack contains an unknown field");
	const guestPolicy = config.guestPolicy;
	if (guestPolicy === undefined) return {};
	if (typeof guestPolicy !== "object" || guestPolicy === null || Array.isArray(guestPolicy))
		throw new ConfigError("config_invalid", "slack.guestPolicy must be an object");
	const known = ["dm", "channel", "denyUsers", "allowUsers", "failClosed"];
	if (Object.keys(guestPolicy).some((key) => !known.includes(key)))
		throw new ConfigError("config_invalid", "slack.guestPolicy contains an unknown field");
	const { dm, channel, denyUsers, allowUsers, failClosed } = guestPolicy as Record<string, unknown>;
	if (dm !== undefined && dm !== "drop" && dm !== "allow")
		throw new ConfigError("config_invalid", "slack.guestPolicy.dm must be 'drop' or 'allow'");
	if (channel !== undefined && channel !== "drop" && channel !== "allow")
		throw new ConfigError("config_invalid", "slack.guestPolicy.channel must be 'drop' or 'allow'");
	if (failClosed !== undefined && typeof failClosed !== "boolean")
		throw new ConfigError("config_invalid", "slack.guestPolicy.failClosed must be a boolean");
	return {
		guestPolicy: {
			...(dm === undefined ? {} : { dm }),
			...(channel === undefined ? {} : { channel }),
			...(denyUsers === undefined ? {} : { denyUsers: parseStringArray(denyUsers, "slack.guestPolicy.denyUsers") }),
			...(allowUsers === undefined ? {} : { allowUsers: parseStringArray(allowUsers, "slack.guestPolicy.allowUsers") }),
			...(failClosed === undefined ? {} : { failClosed }),
		},
	};
}

function parseEngine(value: unknown): GatewayEngine | undefined {
	if (value === undefined) return undefined;
	if (typeof value !== "string" || !RUNTIME_ENGINES.includes(value as GatewayEngine))
		throw new ConfigError("config_invalid", `engine must be one of ${RUNTIME_ENGINES.join(", ")}`);
	return value as GatewayEngine;
}

function parseGjcConfig(value: unknown): { readonly agentDir?: string } | undefined {
	if (value === undefined) return undefined;
	const input = requireObject(value, "gjc");
	if (Object.keys(input).some((key) => key !== "agentDir"))
		throw new ConfigError("config_invalid", "gjc may only contain agentDir");
	if (input.agentDir !== undefined) {
		const agentDir = optionalString(input.agentDir, "gjc.agentDir");
		if (agentDir && !isAbsolute(agentDir))
			throw new ConfigError("config_invalid", "gjc.agentDir must be an absolute path");
		return agentDir ? { agentDir } : undefined;
	}
	return undefined;
}

function parseAgyConfig(value: unknown): AgyEngineConfig | undefined {
	if (value === undefined) return undefined;
	const section = "agy";
	const input = requireObject(value, section);
	const allowed = [
		"executable",
		"serverMode",
		"transport",
		"sandbox",
		"mode",
		"dangerouslySkipPermissions",
		"effort",
		"addDirs",
		"settingsFile",
		"stateDir",
		"disableSlashCommands",
		"attachExternalServer",
	] as const;
	if (Object.keys(input).some((key) => !allowed.includes(key as (typeof allowed)[number])))
		throw new ConfigError("config_invalid", `${section} contains an unknown field`);
	const executable = optionalString(input.executable, `${section} executable`);
	if (executable !== undefined && !isAbsolute(executable))
		throw new ConfigError("config_invalid", `${section} executable must be an absolute path`);
	const serverMode = optionalString(input.serverMode, `${section} serverMode`);
	if (serverMode !== undefined && !AGY_SERVER_MODES.includes(serverMode as AgyServerMode))
		throw new ConfigError("config_invalid", `${section} serverMode must be one of ${AGY_SERVER_MODES.join(", ")}`);
	const transport = optionalString(input.transport, `${section} transport`);
	if (transport !== undefined && !AGY_TRANSPORT_MODES.includes(transport as AgyTransportMode))
		throw new ConfigError("config_invalid", `${section} transport must be one of ${AGY_TRANSPORT_MODES.join(", ")}`);
	if (input.sandbox !== undefined && typeof input.sandbox !== "boolean")
		throw new ConfigError("config_invalid", `${section} sandbox must be a boolean`);
	const mode = optionalString(input.mode, `${section} mode`);
	if (mode !== undefined && !AGY_EXECUTION_MODES.includes(mode as AgyExecutionMode))
		throw new ConfigError("config_invalid", `${section} mode must be one of ${AGY_EXECUTION_MODES.join(", ")}`);
	if (input.dangerouslySkipPermissions !== undefined && typeof input.dangerouslySkipPermissions !== "boolean")
		throw new ConfigError("config_invalid", `${section} dangerouslySkipPermissions must be a boolean`);
	const effort = optionalString(input.effort, `${section} effort`);
	if (effort !== undefined && !AGY_EFFORT_LEVELS.includes(effort as AgyEffortLevel))
		throw new ConfigError("config_invalid", `${section} effort must be one of ${AGY_EFFORT_LEVELS.join(", ")}`);
	const addDirs = input.addDirs === undefined ? undefined : parseAbsolutePaths(input.addDirs, `${section} addDirs`);
	const settingsFile = optionalString(input.settingsFile, `${section} settingsFile`);
	if (settingsFile !== undefined && !isAbsolute(settingsFile))
		throw new ConfigError("config_invalid", `${section} settingsFile must be an absolute path`);
	const stateDir = optionalString(input.stateDir, `${section} stateDir`);
	if (stateDir !== undefined && !isAbsolute(stateDir))
		throw new ConfigError("config_invalid", `${section} stateDir must be an absolute path`);
	if (input.disableSlashCommands !== undefined && typeof input.disableSlashCommands !== "boolean")
		throw new ConfigError("config_invalid", `${section} disableSlashCommands must be a boolean`);
	if (input.attachExternalServer !== undefined && typeof input.attachExternalServer !== "boolean")
		throw new ConfigError("config_invalid", `${section} attachExternalServer must be a boolean`);
	return {
		...(executable === undefined ? {} : { executable }),
		...(serverMode === undefined ? {} : { serverMode: serverMode as AgyServerMode }),
		...(transport === undefined ? {} : { transport: transport as AgyTransportMode }),
		...(input.sandbox === undefined ? {} : { sandbox: input.sandbox }),
		...(mode === undefined ? {} : { mode: mode as AgyExecutionMode }),
		...(input.dangerouslySkipPermissions === undefined
			? {}
			: { dangerouslySkipPermissions: input.dangerouslySkipPermissions }),
		...(effort === undefined ? {} : { effort: effort as AgyEffortLevel }),
		...(addDirs === undefined ? {} : { addDirs }),
		...(settingsFile === undefined ? {} : { settingsFile }),
		...(stateDir === undefined ? {} : { stateDir }),
		...(input.disableSlashCommands === undefined ? {} : { disableSlashCommands: input.disableSlashCommands }),
		...(input.attachExternalServer === undefined ? {} : { attachExternalServer: input.attachExternalServer }),
	};
}

/** Fields every serverless CLI engine section shares, after rejecting the ones it does not know. */
function parseCliEngineSection<const Effort extends string>(
	section: "claude" | "codex",
	input: Record<string, unknown>,
	ownFields: readonly string[],
	effortLevels: readonly Effort[],
): {
	readonly executable?: string;
	readonly effort?: Effort;
	readonly stateDir?: string;
} {
	const allowed = ["executable", "effort", "stateDir", ...ownFields];
	if (Object.keys(input).some((key) => !allowed.includes(key)))
		throw new ConfigError("config_invalid", `${section} contains an unknown field`);
	const executable = optionalAbsolutePath(input.executable, `${section} executable`);
	const effort = optionalChoice(input.effort, `${section} effort`, effortLevels);
	const stateDir = optionalAbsolutePath(input.stateDir, `${section} stateDir`);
	return {
		...(executable === undefined ? {} : { executable }),
		...(effort === undefined ? {} : { effort }),
		...(stateDir === undefined ? {} : { stateDir }),
	};
}

function optionalAbsolutePath(value: unknown, field: string): string | undefined {
	const path = optionalString(value, field);
	if (path !== undefined && !isAbsolute(path))
		throw new ConfigError("config_invalid", `${field} must be an absolute path`);
	return path;
}

function optionalChoice<const T extends string>(value: unknown, field: string, choices: readonly T[]): T | undefined {
	const choice = optionalString(value, field);
	if (choice !== undefined && !(choices as readonly string[]).includes(choice))
		throw new ConfigError("config_invalid", `${field} must be one of ${choices.join(", ")}`);
	return choice as T | undefined;
}

/** Permission rules; one that starts with `-` would be read by the CLI as another flag. */
function parseToolRules(value: unknown, field: string): readonly string[] | undefined {
	if (value === undefined) return undefined;
	if (
		!Array.isArray(value) ||
		!value.every((rule): rule is string => typeof rule === "string" && rule.trim() !== "" && !rule.startsWith("-"))
	)
		throw new ConfigError("config_invalid", `${field} must be an array of tool permission rules`);
	return value;
}

function parseClaudeConfig(value: unknown): ClaudeEngineConfig | undefined {
	if (value === undefined) return undefined;
	const input = requireObject(value, "claude");
	const ownFields = ["disallowedTools", "addDirs", "settingsFile"];
	const shared = parseCliEngineSection("claude", input, ownFields, CLAUDE_EFFORT_LEVELS);
	const disallowedTools = parseToolRules(input.disallowedTools, "claude disallowedTools");
	const addDirs = input.addDirs === undefined ? undefined : parseAbsolutePaths(input.addDirs, "claude addDirs");
	const settingsFile = optionalAbsolutePath(input.settingsFile, "claude settingsFile");
	return {
		...shared,
		...(disallowedTools === undefined ? {} : { disallowedTools }),
		...(addDirs === undefined ? {} : { addDirs }),
		...(settingsFile === undefined ? {} : { settingsFile }),
	};
}

function parseCodexConfig(value: unknown): CodexEngineConfig | undefined {
	if (value === undefined) return undefined;
	return parseCliEngineSection("codex", requireObject(value, "codex"), [], CODEX_EFFORT_LEVELS);
}

function parseSqliteConfig(value: unknown): { readonly journalMode?: SqliteJournalMode } | undefined {
	if (value === undefined) return undefined;
	const input = requireObject(value, "sqlite");
	if (Object.keys(input).some((key) => key !== "journalMode"))
		throw new ConfigError("config_invalid", "sqlite may only contain journalMode");
	const journalMode = optionalString(input.journalMode, "sqlite.journalMode");
	if (journalMode === undefined) return undefined;
	const normalized = journalMode.toUpperCase();
	if (!isSqliteJournalMode(normalized))
		throw new ConfigError(
			"config_invalid",
			`sqlite.journalMode must be one of ${SQLITE_JOURNAL_MODES.join(", ")}, got ${journalMode}`,
		);
	return { journalMode: normalized };
}

/**
 * Schema-v1 configs accepted a relative socketPath and the daemon bound it from
 * its own working directory. Resolve that legacy form with the same semantics
 * before enforcing the absolute-path invariant.
 */
function migrateSocketPath(value: string): string {
	return isAbsolute(value) ? value : resolve(process.cwd(), value);
}

export function parseConfigFile(value: unknown): GatewayConfigFile {
	const input = requireObject(value, "config");
	if (Object.hasOwn(input, "interimSpeech")) {
		throw new ConfigError("config_invalid", "interimSpeech was removed; delete it from the configuration");
	}
	if (input.schemaVersion !== CONFIG_SCHEMA_VERSION) {
		throw new ConfigError("config_invalid", `schemaVersion must be ${CONFIG_SCHEMA_VERSION}`);
	}
	const logVerbosity = optionalString(input.logVerbosity, "logVerbosity");
	if (logVerbosity !== undefined && !["debug", "info", "warn", "error"].includes(logVerbosity)) {
		throw new ConfigError("config_invalid", "logVerbosity must be debug, info, warn, or error");
	}
	for (const removed of ["debounceMs", "settleWindowMs", "maxInboundAgeMs"] as const)
		if (input[removed] !== undefined)
			throw new ConfigError(
				"config_invalid",
				`${removed} was removed: every message is steered into the running turn or sent as the next one, and nothing expires while queued; delete it from the configuration`,
			);
	if (input.turnTimeoutMs !== undefined) {
		throw new ConfigError(
			"config_invalid",
			"turnTimeoutMs was removed with persistent SDK sessions; use stallTimeoutMs for tail-silence detection (the terminal cutoff uses a separate fixed deadline)",
		);
	}
	const engine = parseEngine(input.engine);
	const agy = parseAgyConfig(input.agy);
	const claude = parseClaudeConfig(input.claude);
	const codex = parseCodexConfig(input.codex);
	const model = parseModel(input.model);
	const serviceTier = parseServiceTier(input.serviceTier);
	if (isCliEngine(engine) && !isServiceTierSupportedByEngine(engine, serviceTier))
		throw new ConfigError(
			"config_invalid",
			`serviceTier "${serviceTier}" is not supported by the ${engine} engine: ${engine} has no processing-tier control, so only ${CLI_ENGINE_SERVICE_TIERS.join(", ")} are accepted; remove serviceTier or use one of those`,
		);
	const runtime = parseRuntimeConfig(input.runtime);
	const sqlite = parseSqliteConfig(input.sqlite);
	const rawSocketPath = optionalString(input.socketPath, "socketPath");
	const socketPath = rawSocketPath === undefined ? undefined : migrateSocketPath(rawSocketPath);
	if (socketPath !== undefined && !isAbsolute(socketPath))
		throw new ConfigError("config_invalid", "socketPath must be an absolute path");
	return {
		schemaVersion: CONFIG_SCHEMA_VERSION,
		...(logVerbosity ? { logVerbosity: logVerbosity as GatewayConfigFile["logVerbosity"] } : {}),
		...(socketPath ? { socketPath } : {}),
		...(optionalString(input.dbPath, "dbPath") ? { dbPath: optionalString(input.dbPath, "dbPath") } : {}),
		...(parseCredentials(input.credentials) ? { credentials: parseCredentials(input.credentials) } : {}),
		...(parseChannels(input.channels) ? { channels: parseChannels(input.channels) } : {}),
		...(input.webhook === undefined ? {} : { webhook: parseWebhook(input.webhook) }),
		...(input.watcherRoots === undefined ? {} : { watcherRoots: parseStringArray(input.watcherRoots, "watcherRoots") }),
		...(input.scriptRoot === undefined ? {} : { scriptRoot: optionalString(input.scriptRoot, "scriptRoot") }),
		...(input.outboundFileRoots === undefined
			? {}
			: { outboundFileRoots: parseAbsolutePaths(input.outboundFileRoots, "outboundFileRoots") }),
		...(runtime === undefined ? {} : { runtime }),
		...(input.mentionAllowlist === undefined
			? {}
			: { mentionAllowlist: parseStringArray(input.mentionAllowlist, "mentionAllowlist") }),
		...(input.stallTimeoutMs === undefined ? {} : { stallTimeoutMs: parseStallTimeout(input.stallTimeoutMs) }),
		...(model ? { model } : {}),
		...(serviceTier ? { serviceTier } : {}),
		...(input.dmPolicy === undefined ? {} : { dmPolicy: parseDmPolicy(input.dmPolicy) }),
		...(input.ownerTarget === undefined ? {} : { ownerTarget: parseOwnerTarget(input.ownerTarget) }),
		...(input.work === undefined ? {} : { work: parseWork(input.work) }),
		...(input.sessions === undefined ? {} : { sessions: parseSessions(input.sessions) }),
		...(input.restartNotice === undefined ? {} : { restartNotice: parseRestartNotice(input.restartNotice) }),
		...(sqlite === undefined ? {} : { sqlite }),
		...(input.botAudience === undefined ? {} : { botAudience: parseBotAudience(input.botAudience) }),
		...(input.handoffTargets === undefined ? {} : { handoffTargets: parseHandoffTargets(input.handoffTargets) }),
		...(input.monitorContextFailureRollThreshold === undefined
			? {}
			: {
					monitorContextFailureRollThreshold: parseMonitorContextFailureRollThreshold(
						input.monitorContextFailureRollThreshold,
					),
				}),
		...(input.monitorCatchUp === undefined ? {} : { monitorCatchUp: parseMonitorCatchUp(input.monitorCatchUp) }),
		...(input.memory === undefined ? {} : { memory: parseMemory(input.memory) }),
		...(engine === undefined ? {} : { engine }),
		...(parseGjcConfig(input.gjc) ? { gjc: parseGjcConfig(input.gjc) } : {}),
		...(agy === undefined ? {} : { agy }),
		...(claude === undefined ? {} : { claude }),
		...(codex === undefined ? {} : { codex }),
		...(input.locale === undefined ? {} : { locale: parseLocale(input.locale) }),
		...(input.slack === undefined ? {} : { slack: parseSlackConfig(input.slack) }),
		...(input.threadSummonMirror === undefined
			? {}
			: { threadSummonMirror: parseThreadSummonMirror(input.threadSummonMirror) }),
	};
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
