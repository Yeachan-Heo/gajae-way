import { readFileSync } from "node:fs";
import { join } from "node:path";

export const PROJECT_ENV_FILES = [
	".env",
	".env.local",
	".env.development",
	".env.production",
	".env.test",
	".env.development.local",
	".env.production.local",
	".env.test.local",
] as const;

function projectRoots(env: NodeJS.ProcessEnv): Set<string> {
	const roots = new Set<string>([process.cwd()]);
	if (env.PWD) roots.add(env.PWD);
	return roots;
}

function readProjectEnvFile(root: string, file: (typeof PROJECT_ENV_FILES)[number]): string | undefined {
	try {
		return readFileSync(join(root, file), "utf8");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
		throw error;
	}
}

function selectorKey(name: string): string {
	return process.platform === "win32" ? name.toUpperCase() : name;
}

/**
 * Fail closed when a project dotenv declares an environment selector that is
 * set in the process environment. Bun autoloads these files from the working
 * directory; a repository-selected executable or path must not be trusted.
 */
export function assertTrustedProjectEnvironment(selectorEnvs: readonly string[], env: NodeJS.ProcessEnv): void {
	const selectorEnv = new Set(selectorEnvs);
	for (const root of projectRoots(env)) {
		for (const file of PROJECT_ENV_FILES) {
			const text = readProjectEnvFile(root, file);
			if (text === undefined) continue;
			for (const match of text.matchAll(/^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=/gm)) {
				const name = match[1];
				if (name === undefined) continue;
				const key = selectorKey(name);
				if (selectorEnv.has(key) && env[key] !== undefined) {
					throw new Error(`Cannot trust project-declared ${key}; launch from a clean service directory`);
				}
			}
		}
	}
}

/**
 * Parse one dotenv assignment conservatively. `undefined` means the value could
 * not be proven exact, so callers must fail closed instead of trusting the
 * environment value.
 */
function parseDeclaredDotenvValue(raw: string): string | undefined {
	const trimmed = raw.trim();
	if (trimmed.length === 0) return "";
	const quote = trimmed[0];
	if (quote === '"' || quote === "'") {
		const closing = trimmed.indexOf(quote, 1);
		if (closing < 0) return undefined;
		const trailing = trimmed.slice(closing + 1).trim();
		if (trailing.length > 0 && !trailing.startsWith("#")) return undefined;
		const value = trimmed.slice(1, closing);
		if (value.includes("\\") || value.includes("$") || value.includes("`")) return undefined;
		return value;
	}
	if (
		trimmed.includes('"') ||
		trimmed.includes("'") ||
		trimmed.includes("#") ||
		trimmed.includes("$") ||
		trimmed.includes("\\") ||
		trimmed.includes("`")
	)
		return undefined;
	if (/\s/.test(trimmed)) return undefined;
	return trimmed;
}

/**
 * Returns true when a project dotenv declaration could have supplied the
 * current environment value for `selector`. A false result proves the
 * environment value is an explicit override rather than Bun's dotenv autoload.
 */
export function projectDotenvSuppliesEnvironmentValue(selector: string, env: NodeJS.ProcessEnv): boolean {
	const value = env[selector];
	if (value === undefined) return false;
	for (const root of projectRoots(env)) {
		for (const file of PROJECT_ENV_FILES) {
			const text = readProjectEnvFile(root, file);
			if (text === undefined) continue;
			for (const match of text.matchAll(/^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$/gm)) {
				const name = match[1];
				if (name === undefined) continue;
				if (selectorKey(name) !== selector) continue;
				const declared = parseDeclaredDotenvValue(match[2] ?? "");
				if (declared === undefined || declared === value) return true;
			}
		}
	}
	return false;
}
