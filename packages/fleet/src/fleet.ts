import bootstrapScript from "./bootstrap.sh" with { type: "text" };
import { connectedLogins } from "./credentials";
import { ENGINES, type Engine } from "./login";
import { type Color, colorOf, pictureOf } from "./picture";
import { discardFailed, type Gajae, type GajaeRuntime, type GajaeSize } from "./runtime";
import servicesScript from "./services.sh" with { type: "text" };
import switchScript from "./switch.sh" with { type: "text" };

export const DEFAULT_SIZE: GajaeSize = { cpus: 2, memoryGiB: 4, diskGiB: 20 };

export type ChatCredential =
	| { readonly platform: "slack"; readonly botToken: string; readonly appToken: string }
	| { readonly platform: "discord" | "telegram"; readonly token: string };

export interface GajaeDetail {
	readonly engine: Engine;
	/** The configured default model; gjc cannot answer without one. */
	readonly model?: string;
	readonly loggedIn: boolean;
	/** What it is signed in to: gjc providers, or the engine itself. */
	readonly logins: readonly string[];
	readonly ready: boolean;
	/** Absent when the gajae has no picture yet or wears one somebody chose. */
	readonly color?: Color;
	readonly platforms: readonly string[];
}

function tokenVariables(credential: ChatCredential): Readonly<Record<string, string>> {
	if (credential.platform === "slack")
		return { GAJAEWAY_SLACK_BOT_TOKEN: credential.botToken, GAJAEWAY_SLACK_APP_TOKEN: credential.appToken };
	return { [`GAJAEWAY_${credential.platform.toUpperCase()}_TOKEN`]: credential.token };
}

/** Issues, inspects and retires gajaes on one runtime. */
export class Fleet {
	constructor(readonly runtime: GajaeRuntime) {}

	list(): Promise<readonly Gajae[]> {
		return this.runtime.list();
	}

	/** Creates a gajae and starts its gateway. A failure removes the half-made machine. */
	async issue(name: string, engine: Engine, size: GajaeSize = DEFAULT_SIZE, color: Color = "coral"): Promise<void> {
		if ((await this.list()).some((gajae) => gajae.name === name)) throw new Error(`${name} already exists`);
		// Until this returns the name may belong to somebody else's gajae, so nothing is deleted.
		const identity = await this.runtime.create(name, size);
		try {
			await pictureOf(this.runtime, name, color);
			await this.#must(name, "bootstrap", ["sh", "-s", engine, name], servicesScript + bootstrapScript);
		} catch (error) {
			throw await discardFailed(this.runtime, name, error as Error, identity);
		}
	}

	async inspect(name: string): Promise<GajaeDetail> {
		const script = `${servicesScript}\n[ -f "$HOME/.gajaeway/config.json" ] || { echo "this gajae was never finished" >&2; exit 1; }\njq -c '{engine, model}' "$HOME/.gajaeway/config.json"; gajaeway setup --status; gajaeway status --ready >/dev/null 2>&1 && echo ready || echo waiting; sha256sum "$HOME/.gajaeway/avatar.jpg" 2>/dev/null | cut -d" " -f1`;
		const output = await this.#must(name, "inspect", ["sh", "-c", script]);
		const [config = "", platforms = "", readiness = "", picture = ""] = output.split("\n");
		const { engine, model } = JSON.parse(config) as { engine: Engine; model: unknown };
		if (!ENGINES.includes(engine)) throw new Error(`${name} runs an unsupported engine: ${engine}`);
		const logins = await connectedLogins(this.runtime, name, engine);
		const color = await colorOf(picture.trim());
		return {
			engine,
			...(typeof model === "string" ? { model } : {}),
			loggedIn: logins.length > 0,
			logins,
			ready: readiness === "ready",
			...(color ? { color } : {}),
			platforms: platforms.split(",").filter(Boolean),
		};
	}

	/** Changes what the gajae thinks with. Conversations start fresh; a failure leaves the old engine. */
	async changeEngine(name: string, engine: Engine): Promise<void> {
		await this.#must(name, "changing the engine", ["sh", "-s", engine], `${servicesScript}\n${switchScript}`);
	}

	/** Validates the tokens against the platform from inside the gajae, then starts its adapter. */
	async connect(name: string, credential: ChatCredential, owner?: string): Promise<void> {
		const variables = tokenVariables(credential);
		const values = Object.values(variables);
		if (values.some((value) => !/^\S+$/.test(value))) throw new Error("a token must be a single word");
		// Tokens arrive on stdin, one per line: argv is visible to every process in the gajae.
		const reads = Object.keys(variables).map((key) => `IFS= read -r ${key}; export ${key}; `);
		const script = `set -eu\n${servicesScript}\n${reads.join("")}platform="$1"; shift; gajaeway setup --from-env --adapters "$platform" "$@" >&2; restart_services`;
		const args = [credential.platform, ...(owner ? ["--owner", owner] : [])];
		await this.#must(name, "connect", ["sh", "-c", script, "sh", ...args], `${values.join("\n")}\n`);
	}

	async #must(name: string, step: string, command: readonly string[], stdin?: string): Promise<string> {
		const result = await this.runtime.exec(name, command, stdin);
		if (result.exitCode !== 0)
			throw new Error(`${name}: ${step} failed: ${result.stderr.trim().slice(-1000) || `exit ${result.exitCode}`}`);
		return result.stdout;
	}
}
