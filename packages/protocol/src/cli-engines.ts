import {
	type AgyProbeRunner,
	type AgyVerificationResult,
	compareSemver,
	MIN_AGY_VERSION,
	parseAgyVersion,
	verifyAgyExecutable,
} from "./agy";

/** Runtime engines that drive a vendor CLI per session instead of the gjc broker. */
export const CLI_ENGINES = ["agy", "claude", "codex"] as const;
export type CliEngine = (typeof CLI_ENGINES)[number];

/** Every selectable gateway engine. */
export const RUNTIME_ENGINES = ["gjc", ...CLI_ENGINES] as const;
export type RuntimeEngine = (typeof RUNTIME_ENGINES)[number];

export function isCliEngine(engine: unknown): engine is CliEngine {
	return (CLI_ENGINES as readonly unknown[]).includes(engine);
}

export interface CliEngineSpec {
	readonly engine: CliEngine;
	readonly productName: string;
	/** Command looked up on PATH and in the standard install directories. */
	readonly binary: string;
	/** Environment variable naming an explicit executable. */
	readonly executableEnv: string;
	/** Oldest CLI release whose headless stream contract the gateway was verified against. */
	readonly minVersion: string;
	/** GJC provider prefixes that name this engine's own models; the first is canonical. */
	readonly providerPrefixes: readonly [string, ...string[]];
	/** Whether the CLI can serve a `:off` thinking suffix. */
	readonly thinkingOff: boolean;
	/**
	 * Every turn runs without permission checks or a sandbox. Text from people the
	 * agent was not asked to answer must then never enter a prompt.
	 */
	readonly unrestricted: boolean;
}

export const CLI_ENGINE_SPECS: Readonly<Record<CliEngine, CliEngineSpec>> = {
	agy: {
		engine: "agy",
		productName: "Antigravity CLI",
		binary: "agy",
		executableEnv: "AGY_EXECUTABLE",
		minVersion: MIN_AGY_VERSION,
		providerPrefixes: ["google-antigravity/"],
		thinkingOff: true,
		unrestricted: false,
	},
	claude: {
		engine: "claude",
		productName: "Claude Code",
		binary: "claude",
		executableEnv: "CLAUDE_EXECUTABLE",
		// Requires at least 1.0.122 for `--setting-sources user`; older CLIs are
		// rejected by setup and runtime preflight before a turn can launch.
		minVersion: "2.1.266",
		providerPrefixes: ["anthropic/"],
		thinkingOff: false,
		unrestricted: true,
	},
	codex: {
		engine: "codex",
		productName: "Codex CLI",
		binary: "codex",
		executableEnv: "CODEX_EXECUTABLE",
		minVersion: "0.153.4",
		providerPrefixes: ["openai-codex/", "openai/"],
		thinkingOff: false,
		unrestricted: true,
	},
};

const SEMVER = "(\\d+\\.\\d+\\.\\d+(?:-[0-9A-Za-z.-]+)?(?:\\+[0-9A-Za-z.-]+)?)";
const NAMED_VERSION_RES: Readonly<Record<Exclude<CliEngine, "agy">, RegExp>> = {
	// `2.1.266 (Claude Code)`
	claude: new RegExp(`^\\s*${SEMVER}\\s+\\(Claude Code\\)\\s*$`, "m"),
	// `codex-cli 0.153.4`
	codex: new RegExp(`^\\s*codex-cli\\s+${SEMVER}\\s*$`, "m"),
};

/** Extracts the version from `<cli> --version`; undefined when the output is not that CLI's. */
export function parseCliEngineVersion(engine: CliEngine, output: string): string | undefined {
	return engine === "agy" ? parseAgyVersion(output) : NAMED_VERSION_RES[engine].exec(output)?.[1];
}

/**
 * Shared setup/runtime verification of an engine executable. Claude Code and
 * Codex name themselves in `--version`, so one probe proves both identity and
 * version; agy may answer with a bare version and keeps its `--help` probe.
 */
export async function verifyCliEngineExecutable(
	engine: CliEngine,
	run: AgyProbeRunner,
	options: { readonly timeoutMs: number },
): Promise<AgyVerificationResult> {
	if (engine === "agy") return await verifyAgyExecutable(run, options);
	const timeoutMs = Math.max(1, Math.trunc(options.timeoutMs));
	const probe = "--version" as const;
	let outcome: Awaited<ReturnType<AgyProbeRunner>>;
	try {
		outcome = await run([probe], timeoutMs);
	} catch (error) {
		outcome = { state: "error", detail: error instanceof Error ? error.message : String(error) };
	}
	if (outcome.state === "timeout")
		return { ok: false, reason: "timeout", probe, error: `${engine} --version timed out after ${timeoutMs}ms` };
	if (outcome.state === "error")
		return { ok: false, reason: "error", probe, error: `could not run ${engine} --version (${outcome.detail})` };
	const version = parseCliEngineVersion(engine, `${outcome.stdout}\n${outcome.stderr}`);
	if (outcome.exitCode !== 0 || version === undefined)
		return { ok: false, reason: "invalid-version", probe, error: "invalid version response" };
	const { minVersion } = CLI_ENGINE_SPECS[engine];
	if (compareSemver(version, minVersion) < 0)
		return {
			ok: false,
			reason: "below-minimum",
			probe,
			error: `requires ${engine} >= ${minVersion}, found ${version}`,
			version,
		};
	return { ok: true, version };
}

const THINKING_LEVELS = new Set(["off", "minimal", "low", "medium", "high", "xhigh", "max"]);
const MODEL_ID_RE = /^[a-z0-9][a-z0-9._:/-]{1,127}$/i;

/** Splits a trailing `:<thinking level>` off a selector; other suffixes stay part of the id. */
function splitThinking(selector: string): { readonly model: string; readonly thinking?: string } {
	const at = selector.lastIndexOf(":");
	const suffix = selector.slice(at + 1);
	return at > 0 && THINKING_LEVELS.has(suffix)
		? { model: selector.slice(0, at), thinking: suffix }
		: { model: selector };
}

/** Removes this engine's own GJC provider prefix from a selector. */
export function stripCliProviderPrefix(engine: CliEngine, selector: string): string {
	const prefix = CLI_ENGINE_SPECS[engine].providerPrefixes.find((candidate) => selector.startsWith(candidate));
	return prefix === undefined ? selector : selector.slice(prefix.length).trim();
}

/** Why `engine` cannot serve a string model selector, or undefined when it can. */
export function cliModelSelectorError(engine: CliEngine, raw: string): string | undefined {
	const spec = CLI_ENGINE_SPECS[engine];
	const [prefix] = spec.providerPrefixes;
	const trimmed = raw.trim();
	if (!trimmed) return "model selector must not be empty";
	const bare = stripCliProviderPrefix(engine, trimmed);
	if (!bare) return `model selector "${trimmed}" has no model id after ${prefix}`;
	if (bare.includes("/"))
		return `model selector "${trimmed}" targets another provider; the ${engine} engine only accepts bare ${engine} model ids or ${prefix}<model>`;
	const { model, thinking } = splitThinking(bare);
	if (!MODEL_ID_RE.test(model)) return `model "${trimmed}" is not a valid ${engine} model id`;
	if (thinking === "off" && !spec.thinkingOff)
		return `model selector "${trimmed}" turns thinking off, which the ${engine} engine cannot do; use :low or higher`;
	return undefined;
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
	return value !== null && typeof value === "object" && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: undefined;
}

export type CliProfileResolution =
	| { readonly ok: true; readonly selection: string }
	| { readonly ok: false; readonly error: string };

/**
 * Resolves one GJC profile definition into a selector `engine` can serve. Only
 * a default selector on the engine's own provider qualifies; other providers
 * and role fallback chains cannot be forwarded to the CLI.
 */
export function resolveGjcProfileForCliEngine(engine: CliEngine, definition: unknown): CliProfileResolution {
	const raw = asRecord(asRecord(definition)?.model_mapping)?.default;
	const selectors = (Array.isArray(raw) ? raw : [raw])
		.filter((value): value is string => typeof value === "string")
		.flatMap((value) => value.split(","))
		.map((value) => value.trim())
		.filter(Boolean);
	if (selectors.length === 0) return { ok: false, error: "profile has no default model selector" };
	const { providerPrefixes } = CLI_ENGINE_SPECS[engine];
	for (const selector of selectors) {
		if (!providerPrefixes.some((prefix) => selector.startsWith(prefix))) continue;
		if (cliModelSelectorError(engine, selector) !== undefined) continue;
		return { ok: true, selection: stripCliProviderPrefix(engine, selector) };
	}
	return {
		ok: false,
		error: `profile default model selector does not name a model the ${engine} engine serves (expected ${providerPrefixes[0]}<model>)`,
	};
}
