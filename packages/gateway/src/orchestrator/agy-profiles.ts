import { readFileSync } from "node:fs";
import { join } from "node:path";

export type AgyModelSelection = string | { readonly preset: string };

export type AgySelectionValidation =
	| { readonly ok: true; readonly selection: AgyModelSelection }
	| { readonly ok: false; readonly error: string };

export type AgyProfileResolution =
	| { readonly ok: true; readonly selection: string }
	| { readonly ok: false; readonly error: string };

const AGY_PROVIDER_PREFIX = "google-antigravity/";
const THINKING_LEVELS = new Set(["off", "minimal", "low", "medium", "high", "xhigh", "max"]);
/** Matches the model id grammar accepted by `parseAgyModelsOutput`. */
const AGY_MODEL_ID_RE = /^[a-z0-9][a-z0-9._:/-]{1,127}$/i;

function asRecord(value: unknown): Record<string, unknown> | undefined {
	return value !== null && typeof value === "object" && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: undefined;
}

function defaultSelectors(value: unknown): string[] {
	const values: string[] = [];
	const add = (candidate: unknown): void => {
		if (typeof candidate !== "string") return;
		for (const part of candidate.split(",")) {
			const selector = part.trim();
			if (selector) values.push(selector);
		}
	};
	if (Array.isArray(value)) for (const item of value) add(item);
	else add(value);
	return values;
}

/**
 * Loads the GJC profile definitions from `<agentDir>/models.yml`. Missing or
 * unreadable files yield an empty catalog so AGY literal model IDs keep working.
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
 * Resolves one GJC profile definition into an AGY-compatible model selection.
 * Only profiles whose default selector targets the Antigravity provider are
 * supported; GJC-only providers and role fallback chains cannot be forwarded
 * to `agy --model` literally.
 */
export function resolveGjcProfileToAgy(definition: unknown): AgyProfileResolution {
	const mapping = asRecord(asRecord(definition)?.model_mapping);
	const selectors = defaultSelectors(mapping?.default);
	if (selectors.length === 0) {
		return { ok: false, error: "profile has no default model selector" };
	}
	for (const selector of selectors) {
		if (!selector.startsWith(AGY_PROVIDER_PREFIX)) continue;
		const bare = selector.slice(AGY_PROVIDER_PREFIX.length).trim();
		if (!bare) continue;
		let model = bare;
		let thinking: string | undefined;
		const at = bare.lastIndexOf(":");
		if (at > 0) {
			const suffix = bare.slice(at + 1);
			if (THINKING_LEVELS.has(suffix)) {
				model = bare.slice(0, at);
				thinking = suffix;
			}
		}
		if (!AGY_MODEL_ID_RE.test(model)) continue;
		return { ok: true, selection: thinking ? `${model}:${thinking}` : model };
	}
	return {
		ok: false,
		error: `profile default model selector is not an agy model (expected ${AGY_PROVIDER_PREFIX}<model>)`,
	};
}

function validateAgyStringSelection(raw: string): AgySelectionValidation {
	const trimmed = raw.trim();
	if (!trimmed) return { ok: false, error: "model selector must not be empty" };
	let model = trimmed;
	if (model.startsWith(AGY_PROVIDER_PREFIX)) model = model.slice(AGY_PROVIDER_PREFIX.length).trim();
	if (!model) {
		return { ok: false, error: `model selector "${trimmed}" is missing an agy model id after ${AGY_PROVIDER_PREFIX}` };
	}
	if (model.includes("/")) {
		return {
			ok: false,
			error: `model selector "${trimmed}" targets another provider; the agy engine only accepts bare agy model ids or ${AGY_PROVIDER_PREFIX}<model>`,
		};
	}
	let bare = model;
	const at = bare.lastIndexOf(":");
	if (at > 0 && THINKING_LEVELS.has(bare.slice(at + 1))) bare = bare.slice(0, at);
	if (!AGY_MODEL_ID_RE.test(bare)) {
		return { ok: false, error: `model "${trimmed}" is not a valid agy model id` };
	}
	return { ok: true, selection: raw };
}

/**
 * Validates a model selection at AGY ingress (config load, `/model set`, and
 * monitor registry writes). GJC profile presets are resolved into AGY model
 * selections first; unknown presets are validated with the same provider-aware
 * rules as string selectors so `{preset: "openai/gpt-6-luna"}` cannot bypass
 * the non-AGY provider rejection.
 */
export function validateAgyModelSelectionSync(
	selection: AgyModelSelection,
	agentDir: string | undefined,
): AgySelectionValidation {
	if (typeof selection === "string") return validateAgyStringSelection(selection);
	const preset = selection.preset.trim();
	if (!preset) return { ok: false, error: "model preset must not be empty" };
	const profiles = loadGjcProfilesSync(agentDir);
	if (profiles.has(preset)) {
		const resolved = resolveGjcProfileToAgy(profiles.get(preset));
		if (!resolved.ok) {
			return { ok: false, error: `GJC profile "${preset}" is not supported by the agy engine (${resolved.error})` };
		}
		return { ok: true, selection: { preset: resolved.selection } };
	}
	const validated = validateAgyStringSelection(preset);
	if (!validated.ok) return validated;
	return { ok: true, selection };
}

export async function validateAgyModelSelection(
	selection: AgyModelSelection,
	agentDir: string | undefined,
): Promise<AgySelectionValidation> {
	return validateAgyModelSelectionSync(selection, agentDir);
}
