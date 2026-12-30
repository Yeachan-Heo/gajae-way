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

/**
 * Fail closed when a project dotenv declares an environment selector that is
 * set in the process environment. Bun autoloads these files from the working
 * directory; a repository-selected executable or path must not be trusted.
 */
export function assertTrustedProjectEnvironment(selectorEnvs: readonly string[], env: NodeJS.ProcessEnv): void {
	const selectorEnv = new Set(selectorEnvs);
	const roots = new Set<string>([process.cwd()]);
	if (env.PWD) roots.add(env.PWD);
	for (const root of roots) {
		for (const file of PROJECT_ENV_FILES) {
			let text: string;
			try {
				text = readFileSync(join(root, file), "utf8");
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code === "ENOENT") continue;
				throw error;
			}
			for (const match of text.matchAll(/^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=/gm)) {
				const name = match[1];
				if (name === undefined) continue;
				const key = process.platform === "win32" ? name.toUpperCase() : name;
				if (selectorEnv.has(key) && env[key] !== undefined) {
					throw new Error(`Cannot trust project-declared ${key}; launch from a clean service directory`);
				}
			}
		}
	}
}
