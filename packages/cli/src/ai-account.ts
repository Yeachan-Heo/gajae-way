import { mkdir, readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { acquireLease, homeLayout } from "@gajae-gateway/home";
import type { GjcInstallRunner } from "./gjc-install";
import { installPinnedGjcForServices, servicePinManifest } from "./services";
import {
	type BrokerAgentRunResult,
	readJsonObject,
	redact,
	SETUP_ENGINES,
	type SetupEngine,
	writePrivateFile,
} from "./setup";

/**
 * The bot's own AI account: its sign-in lives in the private broker agent
 * directory, never shared with the operator's GJC, because rotating OAuth
 * tokens used from two stores invalidate each other.
 */

/** Sign-ins offered during onboarding, with the default model of the pinned GJC for each. */
export const LOGIN_PROVIDERS = {
	anthropic: { model: "anthropic/claude-sonnet-5" },
	"openai-codex": { model: "openai-codex/gpt-5.5" },
} as const;
export type LoginProvider = keyof typeof LOGIN_PROVIDERS;

export const API_KEY_PROVIDERS = {
	anthropic: { env: "ANTHROPIC_API_KEY", model: "anthropic/claude-sonnet-5" },
	openai: { env: "OPENAI_API_KEY", model: "openai/gpt-5.4" },
	openrouter: { env: "OPENROUTER_API_KEY", model: "openrouter/openai/gpt-5.4" },
	google: { env: "GEMINI_API_KEY", model: "google/gemini-2.5-pro" },
} as const;
export type ApiKeyProvider = keyof typeof API_KEY_PROVIDERS;

/** Agent CLIs that keep their own sign-in, each with a command that makes its model answer once. */
const CLI_CHECKS: Readonly<Record<string, readonly string[]>> = {
	agy: ["agy", "-p", "Reply with OK."],
	claude: ["claude", "-p", "Reply with OK."],
	codex: ["codex", "exec", "--skip-git-repo-check", "-s", "read-only", "Reply with OK."],
};

const MODEL_CHECK_TIMEOUT_MS = 90_000;
const COMMAND_TIMEOUT_MS = 60_000;

export type AccountRunner = (
	command: readonly string[],
	options: { readonly env: Record<string, string>; readonly cwd: string; readonly timeoutMs: number },
) => Promise<BrokerAgentRunResult>;

const defaultAccountRunner: AccountRunner = async (command, options) => {
	const child = Bun.spawn([...command], {
		env: options.env,
		cwd: options.cwd,
		stdin: "ignore",
		stdout: "pipe",
		stderr: "pipe",
	});
	let timedOut = false;
	const timer = setTimeout(() => {
		timedOut = true;
		child.kill("SIGKILL");
	}, options.timeoutMs);
	try {
		const [stdout, stderr, exitCode] = await Promise.all([
			new Response(child.stdout).text(),
			new Response(child.stderr).text(),
			child.exited,
		]);
		return timedOut
			? { exitCode: 1, stdout: "", stderr: `no answer within ${options.timeoutMs / 1_000} seconds` }
			: { exitCode, stdout, stderr };
	} finally {
		clearTimeout(timer);
	}
};

export interface AiAccountOptions {
	readonly home: string;
	readonly binDir: string;
	readonly env?: NodeJS.ProcessEnv;
	readonly gjcInstallRunner?: GjcInstallRunner;
	readonly run?: AccountRunner;
}

export type ModelSelection = string | { readonly preset: string };
export type ModelCheck = { readonly ok: true } | { readonly ok: false; readonly reason: string };

export type LoginStatus = "starting" | "waiting" | "done" | "failed";

/** One `gjc auth-broker login` child: it prints a URL, then takes the browser callback or a pasted code. */
export interface LoginSession {
	readonly status: LoginStatus;
	readonly url?: string;
	readonly error?: string;
	readonly finished: Promise<void>;
	submitCode(code: string): void;
	cancel(): void;
}

function parseEnvironmentFile(text: string): Record<string, string> {
	const values: Record<string, string> = {};
	for (const raw of text.split(/\r?\n/)) {
		const separator = raw.indexOf("=");
		if (raw.trim() === "" || raw.trim().startsWith("#") || separator <= 0) continue;
		values[raw.slice(0, separator).trim()] = raw.slice(separator + 1);
	}
	return values;
}

/** The last meaningful line a failed command printed, bounded and without secrets. */
function failureReason(result: BrokerAgentRunResult, secrets: Iterable<string>): string {
	const lines = `${result.stdout}\n${result.stderr}`
		.split("\n")
		.map((line) => line.trim())
		.filter((line) => line !== "" && !line.startsWith("at ") && !line.includes("crash recorded at"));
	const line = lines.find((candidate) => /error|failed|not found/i.test(candidate)) ?? lines.at(-1);
	return redact(line ?? `exited with status ${result.exitCode}`, secrets).slice(0, 400);
}

export class AiAccount {
	readonly #options: AiAccountOptions;
	readonly #env: NodeJS.ProcessEnv;
	readonly #run: AccountRunner;

	constructor(options: AiAccountOptions) {
		this.#options = options;
		this.#env = options.env ?? process.env;
		this.#run = options.run ?? defaultAccountRunner;
	}

	get #layout() {
		return homeLayout(this.#options.home);
	}

	/**
	 * Installs the pinned GJC and creates the private agent directory. Copies the
	 * operator's API keys and model settings when there are any; someone who never
	 * used GJC gets an empty profile first, because provisioning needs a source.
	 */
	async prepare(): Promise<void> {
		const { home, binDir } = this.#options;
		await mkdir(home, { recursive: true, mode: 0o700 });
		await using _lease = await acquireLease(home, "update");
		if (!(await Bun.file(this.#layout.gjcExecutable()).exists()))
			await installPinnedGjcForServices({
				home,
				manifestPath: servicePinManifest(binDir, this.#env),
				...(this.#options.gjcInstallRunner === undefined ? {} : { runner: this.#options.gjcInstallRunner }),
			});
		if (await Bun.file(this.#layout.brokerProvisionManifest).exists()) return;
		const env = { ...this.#baseEnv(), GAJAEWAY_HOME: home };
		const provision = () =>
			this.#run([join(binDir, "gajaeway-gateway"), "broker-agent", "provision", "--mode", "force"], {
				env,
				cwd: home,
				timeoutMs: COMMAND_TIMEOUT_MS,
			});
		let result = await provision();
		if (result.exitCode !== 0 && `${result.stdout}\n${result.stderr}`.includes("agent_source_missing")) {
			// Any store-backed GJC command creates the empty default profile.
			const seeded = await this.#run([this.#layout.gjcExecutable(), "accounts", "list", "--json"], {
				env: this.#baseEnv(),
				cwd: home,
				timeoutMs: COMMAND_TIMEOUT_MS,
			});
			if (seeded.exitCode !== 0) throw new Error(`could not create a GJC profile: ${failureReason(seeded, [])}`);
			result = await provision();
		}
		if (result.exitCode !== 0)
			throw new Error(`could not prepare the bot's agent directory: ${failureReason(result, [])}`);
	}

	/** Agent CLIs on this computer that this gateway can run as its engine. */
	installedClis(): SetupEngine[] {
		return SETUP_ENGINES.filter(
			(engine) => CLI_CHECKS[engine] && Bun.which(engine, { PATH: this.#env.PATH ?? "" }) !== null,
		);
	}

	/** Asks an agent CLI's model for one short answer with that CLI's own sign-in. */
	async checkCli(engine: SetupEngine): Promise<ModelCheck> {
		const [name, ...args] = CLI_CHECKS[engine] ?? [];
		const executable = name && Bun.which(name, { PATH: this.#env.PATH ?? "" });
		if (!executable) return { ok: false, reason: `${engine} is not installed on this computer` };
		const env = Object.fromEntries(Object.entries(this.#env).filter((e): e is [string, string] => e[1] !== undefined));
		const result = await this.#run([executable, ...args], {
			env,
			cwd: this.#options.home,
			timeoutMs: MODEL_CHECK_TIMEOUT_MS,
		});
		return result.exitCode === 0 && result.stdout.trim() !== ""
			? { ok: true }
			: { ok: false, reason: `${engine}: ${failureReason(result, [])}` };
	}

	async configuredModel(): Promise<ModelSelection | undefined> {
		const model = (await readJsonObject(join(this.#options.home, "config.json")))?.model;
		if (typeof model === "string") return model;
		const preset = (model as { preset?: unknown } | undefined)?.preset;
		return typeof preset === "string" ? { preset } : undefined;
	}

	/** Keeps a model the operator already chose from this provider; otherwise the provider's default. */
	async modelFor(provider: string, recommended: string): Promise<string> {
		const current = await this.configuredModel();
		return typeof current === "string" && current.startsWith(`${provider}/`) ? current : recommended;
	}

	/** Writes `model` into an existing config.json. False when there is none yet. */
	async saveModel(model: string): Promise<boolean> {
		const path = join(this.#options.home, "config.json");
		const config = await readJsonObject(path);
		if (config === undefined) return false;
		await writePrivateFile(path, `${JSON.stringify({ ...config, model }, null, "\t")}\n`);
		return true;
	}

	/**
	 * Asks the model for one short answer with the environment the broker service
	 * gives its sessions, so a key that exists only in this shell does not count.
	 */
	async check(model?: ModelSelection, extraEnv: Record<string, string> = {}): Promise<ModelCheck> {
		const selection = model ?? (await this.configuredModel());
		const brokerEnv = { ...(await this.#brokerEnv()), ...extraEnv };
		const result = await this.#run(
			[
				this.#layout.gjcExecutable(),
				"-p",
				"--no-session",
				"--no-tools",
				"--no-rules",
				"--no-mcp",
				...(selection === undefined
					? []
					: [typeof selection === "string" ? `--model=${selection}` : `--mpreset=${selection.preset}`]),
				"Reply with OK.",
			],
			{ env: await this.#agentEnv(brokerEnv), cwd: this.#options.home, timeoutMs: MODEL_CHECK_TIMEOUT_MS },
		);
		if (result.exitCode === 0 && result.stdout.trim() !== "") return { ok: true };
		return { ok: false, reason: failureReason(result, Object.values(brokerEnv)) };
	}

	/** Stores a key only after the model answered with it. */
	async useApiKey(
		provider: ApiKeyProvider,
		key: string,
	): Promise<{ readonly check: ModelCheck; readonly model: string }> {
		const { env, model: recommended } = API_KEY_PROVIDERS[provider];
		const model = await this.modelFor(provider, recommended);
		if (!/^[\x21-\x7e]{8,512}$/.test(key))
			return { check: { ok: false, reason: "this does not look like an API key" }, model };
		const check = await this.check(model, { [env]: key });
		if (check.ok) {
			const path = join(this.#options.home, "broker.env");
			const kept = (await this.#readBrokerEnv())
				.split(/\r?\n/)
				.filter((line) => line !== "" && line.slice(0, line.indexOf("=")).trim() !== env);
			await writePrivateFile(path, `${[...kept, `${env}=${key}`].join("\n")}\n`);
		}
		return { check, model };
	}

	async login(provider: LoginProvider): Promise<LoginSession> {
		const child = Bun.spawn([this.#layout.gjcExecutable(), "auth-broker", "login", provider], {
			env: await this.#agentEnv({}),
			cwd: this.#options.home,
			stdin: "pipe",
			stdout: "pipe",
			stderr: "pipe",
		});
		const state: { status: LoginStatus; url?: string; error?: string } = { status: "starting" };
		let stdout = "";
		const readOutput = async () => {
			const decoder = new TextDecoder();
			for await (const chunk of child.stdout) {
				stdout += decoder.decode(chunk, { stream: true });
				// Wait for the whitespace after the URL: a chunk may end inside it.
				const url = stdout.match(/https:\/\/\S+(?=\s)/)?.[0];
				if (url && state.status === "starting") Object.assign(state, { status: "waiting", url });
			}
		};
		const finished = (async () => {
			const [, stderr, exitCode] = await Promise.all([readOutput(), new Response(child.stderr).text(), child.exited]);
			if (exitCode === 0) state.status = "done";
			else
				Object.assign(state, {
					status: "failed",
					error: failureReason({ exitCode, stdout: "", stderr }, []),
				});
		})();
		return {
			get status() {
				return state.status;
			},
			get url() {
				return state.url;
			},
			get error() {
				return state.error;
			},
			finished,
			submitCode: (code) => {
				child.stdin.write(`${code.replace(/[\r\n]/g, "").trim()}\n`);
				child.stdin.flush();
			},
			cancel: () => child.kill(),
		};
	}

	#baseEnv(): Record<string, string> {
		const env: Record<string, string> = {
			HOME: this.#env.HOME || homedir(),
			PATH: this.#env.PATH ?? "",
			LANG: this.#env.LANG ?? "C",
		};
		if (this.#env.XDG_DATA_HOME) env.XDG_DATA_HOME = this.#env.XDG_DATA_HOME;
		return env;
	}

	async #agentEnv(brokerEnv: Record<string, string>): Promise<Record<string, string>> {
		const gjc = (await readJsonObject(join(this.#options.home, "config.json")))?.gjc as
			| { agentDir?: unknown }
			| undefined;
		return {
			HOME: this.#env.HOME || homedir(),
			PATH: this.#env.PATH ?? "",
			LANG: this.#env.LANG ?? "C",
			...brokerEnv,
			GJC_CODING_AGENT_DIR: typeof gjc?.agentDir === "string" ? gjc.agentDir : this.#layout.brokerAgentDir,
			GJC_SDK_BROKER_AUTOSTART: "0",
		};
	}

	async #readBrokerEnv(): Promise<string> {
		try {
			return await readFile(join(this.#options.home, "broker.env"), "utf8");
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === "ENOENT") return "";
			throw error;
		}
	}

	async #brokerEnv(): Promise<Record<string, string>> {
		return parseEnvironmentFile(await this.#readBrokerEnv());
	}
}
