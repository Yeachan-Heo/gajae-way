import type { GajaeRuntime } from "./runtime";

export const ENGINES = ["claude", "codex", "agy", "gjc"] as const;
export type Engine = (typeof ENGINES)[number];

/** Sign-ins that need neither a terminal nor a browser on the same machine. gjc has one per provider,
 * but never Antigravity: that account is used only through its own CLI, the agy engine. */
export const LOGIN_METHODS = ["claude", "codex", "agy", "gjc-codex", "gjc-claude"] as const;
export type LoginMethod = (typeof LOGIN_METHODS)[number];

const GJC_LOGIN =
	'env GJC_CODING_AGENT_DIR="$HOME/.gajaeway/broker/agent" "$HOME/.gajaeway/gjc/current/bin/gjc" auth-broker login';

/**
 * Verified over plain pipes against Claude Code 2.1.358, Codex 0.180.0, agy
 * 1.6.7 and gjc 0.24.3: each prints its sign-in link, then waits. The Codex
 * logins poll for a device code; the others read an authorization code from stdin.
 */
const COMMANDS: Readonly<Record<LoginMethod, string>> = {
	claude: "claude auth login --claudeai",
	codex: "codex login --device-auth",
	agy: "agy login --no-browser",
	"gjc-codex": `${GJC_LOGIN} openai-codex-device`,
	"gjc-claude": `${GJC_LOGIN} anthropic`,
};

/** Non-login shells in a gajae do not have the user's bin directory on PATH. */
export const GUEST_PATH = 'export PATH="$HOME/.local/bin:$PATH"; ';

export interface LoginPrompt {
	readonly url: string;
	/** Device-code logins only: the code to type on the page. */
	readonly userCode?: string;
	/** Whether the page hands back a code that must be passed to `submit`. */
	readonly needsCode: boolean;
}

const LOGIN_HOSTS: Readonly<Record<LoginMethod, readonly string[]>> = {
	claude: ["claude.ai", "claude.com", "platform.claude.com"],
	codex: ["auth.openai.com"],
	agy: ["accounts.google.com"],
	"gjc-codex": ["auth.openai.com"],
	"gjc-claude": ["claude.ai"],
};

/** Extracts the sign-in prompt once the CLI has printed all of it. */
export function parseLoginPrompt(method: LoginMethod, output: string): LoginPrompt | undefined {
	const text = Bun.stripANSI(output);
	// Only a terminated URL is complete; output arrives in arbitrary chunks.
	const url = /https:\/\/\S+(?=\s)/.exec(text)?.[0];
	if (!url) return undefined;
	// The link is opened in the user's browser, so guest output must not choose where it leads.
	if (!LOGIN_HOSTS[method].includes(new URL(url).hostname))
		throw new Error(`${method} printed an unexpected login URL`);
	if (method !== "codex" && method !== "gjc-codex") return { url, needsCode: true };
	const userCode = /^\s*(?:Enter code: )?([A-Z0-9]{4}-[A-Z0-9]{4,6})\s*$/m.exec(text)?.[1];
	return userCode ? { url, userCode, needsCode: false } : undefined;
}

export interface LoginSession {
	readonly prompt: LoginPrompt;
	/** Resolves when the CLI has stored the login; rejects when it was refused or timed out. */
	readonly done: Promise<void>;
	submit(code: string): void;
	cancel(): void;
}

export interface LoginOptions {
	readonly promptTimeoutMs?: number;
	readonly timeoutMs?: number;
}

/** Signs an engine in from inside its gajae, so no other machine ever shares the refresh token. */
export async function startLogin(
	runtime: GajaeRuntime,
	name: string,
	method: LoginMethod,
	options: LoginOptions = {},
): Promise<LoginSession> {
	await runtime.verify(name);
	const timeoutMs = options.timeoutMs ?? 15 * 60_000;
	// The guest-side timeout also ends the CLI when the host connection is cut.
	const script = `${GUEST_PATH}exec timeout ${Math.ceil(timeoutMs / 1000)} ${COMMANDS[method]} 2>&1`;
	const child = Bun.spawn([...runtime.hostCommand(name, ["sh", "-c", script])], {
		stdin: "pipe",
		stdout: "pipe",
		stderr: "ignore",
	});
	let output = "";
	const prompt = Promise.withResolvers<LoginPrompt>();
	const promptTimer = setTimeout(
		() => prompt.reject(new Error(`${method} did not print a login link`)),
		options.promptTimeoutMs ?? 30_000,
	);
	const done = (async () => {
		const decoder = new TextDecoder();
		let prompted = false;
		for await (const chunk of child.stdout) {
			output += decoder.decode(chunk, { stream: true });
			if (prompted) continue;
			const parsed = parseLoginPrompt(method, output);
			if (!parsed) continue;
			prompted = true;
			prompt.resolve(parsed);
		}
		const exitCode = await child.exited;
		// The output can echo a pasted code, so it never becomes part of an error.
		if (exitCode !== 0) throw new Error(`${method} login did not complete (exit ${exitCode})`);
	})();
	done.then(() => prompt.reject(new Error(`${method} exited without a login link`)), prompt.reject);
	try {
		return {
			prompt: await prompt.promise,
			done,
			submit(code) {
				const value = code.trim();
				if (!value || /[\r\n]/.test(value)) throw new Error("the code must be a single line");
				child.stdin.write(`${value}\n`);
				child.stdin.flush();
			},
			cancel: () => child.kill(),
		};
	} catch (error) {
		child.kill();
		throw error;
	} finally {
		clearTimeout(promptTimer);
	}
}
