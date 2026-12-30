import { readFileSync } from "node:fs";
import { join } from "node:path";
import { type CliEngine, cliModelSelectorError, resolveGjcProfileForCliEngine } from "@gajae-gateway/protocol";

export type CliModelSelection = string | { readonly preset: string };

export type CliSelectionValidation =
	| { readonly ok: true; readonly selection: CliModelSelection }
	| { readonly ok: false; readonly error: string };

function asRecord(value: unknown): Record<string, unknown> | undefined {
	return value !== null && typeof value === "object" && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: undefined;
}

/**
 * Loads the GJC profile definitions from `<agentDir>/models.yml`. Missing or
 * unreadable files yield an empty catalog so literal CLI model ids keep working.
 */
function loadGjcProfilesSync(agentDir: string | undefined): Map<string, unknown> {
	const profiles = new Map<string, unknown>();
	if (!agentDir) return profiles;
	try {
		const parsed = Bun.YAML.parse(readFileSync(join(agentDir, "models.yml"), "utf8")) as unknown;
		const map = asRecord(asRecord(parsed)?.profiles);
		if (!map) return profiles;
		for (const [name, definition] of Object.entries(map)) profiles.set(name, definition);
	} catch {
		// Missing or malformed models.yml: there are no GJC profiles to resolve.
	}
	return profiles;
}

export async function loadGjcProfiles(agentDir: string | undefined): Promise<Map<string, unknown>> {
	return loadGjcProfilesSync(agentDir);
}

/**
 * Validates a model selection at a CLI engine's ingress (config load, `/model
 * set`, and monitor registry writes). GJC profile presets are resolved into the
 * engine's own selector first; unknown presets are validated with the same
 * provider-aware rules as string selectors so a preset naming another provider
 * cannot bypass the rejection.
 */
export function validateCliModelSelectionSync(
	engine: CliEngine,
	selection: CliModelSelection,
	agentDir: string | undefined,
): CliSelectionValidation {
	if (typeof selection === "string") {
		const error = cliModelSelectorError(engine, selection);
		return error === undefined ? { ok: true, selection } : { ok: false, error };
	}
	const preset = selection.preset.trim();
	if (!preset) return { ok: false, error: "model preset must not be empty" };
	const profiles = loadGjcProfilesSync(agentDir);
	if (profiles.has(preset)) {
		const resolved = resolveGjcProfileForCliEngine(engine, profiles.get(preset));
		if (!resolved.ok)
			return {
				ok: false,
				error: `GJC profile "${preset}" is not supported by the ${engine} engine (${resolved.error})`,
			};
		return { ok: true, selection: { preset: resolved.selection } };
	}
	const error = cliModelSelectorError(engine, preset);
	return error === undefined ? { ok: true, selection } : { ok: false, error };
}

export async function validateCliModelSelection(
	engine: CliEngine,
	selection: CliModelSelection,
	agentDir: string | undefined,
): Promise<CliSelectionValidation> {
	return validateCliModelSelectionSync(engine, selection, agentDir);
}
