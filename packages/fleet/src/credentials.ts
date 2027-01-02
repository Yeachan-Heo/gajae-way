import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { type Engine, GUEST_PATH } from "./login";
import { type CommandRunner, type GajaeRuntime, runCommand } from "./runtime";

/**
 * Engines whose login is one file. gjc is excluded: its store is a database, and
 * provisioning a broker from a copy drops the Claude and Codex logins anyway.
 */
export const COPY_ENGINES = ["claude", "codex", "agy"] as const satisfies readonly Engine[];
export type CopyEngine = (typeof COPY_ENGINES)[number];

interface EngineLogin {
	/** Where the CLI keeps its login, relative to the home directory, here and in a gajae. */
	readonly file: string;
	/** Exits 0 only when the CLI itself considers the login usable. */
	readonly status: string;
}

/** Prints one connected provider per line. A custom API counts as well: it needs no login. */
const GJC_STATUS = `if test -s "$HOME/.gajaeway/secrets/custom-api-key"; then echo custom; fi; GJC_CODING_AGENT_DIR="$HOME/.gajaeway/broker/agent" "$HOME/.gajaeway/gjc/current/bin/gjc" accounts list --json | jq -r '.accounts[] | select(.source != "env" and (.disabled | not)) | .provider'`;

const LOGINS: Readonly<Record<CopyEngine, EngineLogin>> = {
	claude: { file: ".claude/.credentials.json", status: "claude auth status | jq -e .loggedIn" },
	codex: { file: ".codex/auth.json", status: "codex login status" },
	agy: { file: ".gemini/antigravity-cli/antigravity-oauth-token-unified", status: "agy login --status" },
};

export interface LocalSource {
	readonly home?: string;
	readonly platform?: NodeJS.Platform;
	readonly run?: CommandRunner;
}

/**
 * Reads this computer's own login for `engine`; undefined when there is none.
 * Claude and Codex rotate refresh tokens, so a copied login and its original
 * can sign each other out. Signing in from inside the gajae avoids that.
 */
export async function readLocalLogin(engine: CopyEngine, source: LocalSource = {}): Promise<string | undefined> {
	const { home = homedir(), platform = process.platform, run = runCommand } = source;
	if (engine === "claude" && platform === "darwin") {
		// Claude Code keeps its login in the keychain on macOS, not in the file.
		const found = await run(["security", "find-generic-password", "-s", "Claude Code-credentials", "-w"]);
		if (found.exitCode === 0 && found.stdout.trim()) return found.stdout.trim();
	}
	try {
		return (await readFile(join(home, LOGINS[engine].file), "utf8")) || undefined;
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
		throw error;
	}
}

/** What the engine can use: for gjc its providers, for the others the engine itself once signed in. */
export async function connectedLogins(runtime: GajaeRuntime, name: string, engine: Engine): Promise<readonly string[]> {
	const status = engine === "gjc" ? GJC_STATUS : LOGINS[engine].status;
	const result = await runtime.exec(name, ["sh", "-c", `${GUEST_PATH}${status}`]);
	if (engine === "gjc") return [...new Set(result.stdout.split("\n").filter(Boolean))];
	return result.exitCode === 0 ? [engine] : [];
}

/** Places a login in a gajae and confirms that the engine accepts it there. */
export async function installLogin(
	runtime: GajaeRuntime,
	name: string,
	engine: CopyEngine,
	secret: string,
): Promise<void> {
	const script =
		'set -eu; umask 077; target="$HOME/$1"; mkdir -p "$(dirname "$target")"; cat > "$target.tmp"; mv "$target.tmp" "$target"';
	const written = await runtime.exec(name, ["sh", "-c", script, "sh", LOGINS[engine].file], secret);
	if (written.exitCode !== 0) throw new Error(`could not store the ${engine} login: ${written.stderr.trim()}`);
	if ((await connectedLogins(runtime, name, engine)).length === 0)
		throw new Error(`${engine} did not accept the copied login; sign in from the gajae instead`);
}
