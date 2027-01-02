import { parseAgyModelsOutput } from "../../gateway/src/orchestrator/agy-stream";
import { parseListModelsOutput } from "../../gateway/src/orchestrator/broker";
import { claudeRuntimeAdapter } from "../../gateway/src/orchestrator/claude-engine";
import { parseCodexModels } from "../../gateway/src/orchestrator/codex-engine";
import { cliModelSelectorError } from "../../protocol/src/cli-engines";
import { type Engine, GUEST_PATH } from "./login";
import type { CommandResult, GajaeRuntime } from "./runtime";
import servicesScript from "./services.sh" with { type: "text" };

/** Wire formats gjc speaks. Most self-hosted servers and proxies implement the first. */
export const API_FORMATS = ["openai-completions", "openai-responses", "anthropic-messages"] as const;
export type ApiFormat = (typeof API_FORMATS)[number];

/** A model server of the user's own. Only the gjc engine can use one. */
export interface CustomApi {
	readonly baseUrl: string;
	readonly format: ApiFormat;
	readonly apiKey: string;
	/** Without one, the models come from the server's own `/models` list. */
	readonly model?: string;
}

/** Plain HTTP stays on one computer here; the last name is how a VM reaches the Mac it runs on. */
const LOCAL_HOSTS = ["localhost", "127.0.0.1", "[::1]", "host.lima.internal"];

export function assertCustomApi(api: CustomApi): void {
	let url: URL | undefined;
	try {
		url = new URL(api.baseUrl);
	} catch {
		// Reported below; the parser's own message repeats the input.
	}
	if (!url || !["http:", "https:"].includes(url.protocol) || url.username || url.password)
		throw new Error("the API address must be an http(s) URL without credentials in it");
	if (url.protocol === "http:" && !LOCAL_HOSTS.includes(url.hostname))
		throw new Error("the API address must use https://; http:// would send the key and every message unencrypted");
	if (!/^[!-~]+$/.test(api.apiKey)) throw new Error("the API key must be a single word");
	if (api.model !== undefined && !/^[!-~]+$/.test(api.model)) throw new Error("the model name must be a single word");
	if (api.format === "anthropic-messages" && !api.model)
		throw new Error("an Anthropic-compatible API needs a model name; its models cannot be listed");
}

/**
 * Runs inside the gajae. gjc resolves the key from the broker's environment, and
 * the copy under `secrets/` is what the gateway's redactor and `listModels` read.
 */
const WRITE_API = `
const { mkdir, readFile, rename, writeFile } = require("node:fs/promises");
const home = process.env.HOME + "/.gajaeway";
const api = await Bun.stdin.json();
const read = (path) => readFile(path, "utf8").catch((error) => { if (error.code === "ENOENT") return ""; throw error; });
const write = async (path, text) => { await writeFile(path + ".tmp", text, { mode: 0o600 }); await rename(path + ".tmp", path); };
await mkdir(home + "/secrets", { recursive: true, mode: 0o700 });
await write(home + "/secrets/custom-api-key", api.apiKey + "\\n");
const env = (await read(home + "/broker.env")).split("\\n").filter((line) => line && !line.startsWith("GAJAE_CUSTOM_API_KEY="));
await write(home + "/broker.env", [...env, "GAJAE_CUSTOM_API_KEY=" + api.apiKey, ""].join("\\n"));
const models = Bun.YAML.parse(await read(home + "/broker/agent/models.yml")) ?? {};
models.providers = { ...models.providers, custom: {
	baseUrl: api.baseUrl, apiKeyEnv: "GAJAE_CUSTOM_API_KEY", api: api.format, auth: "apiKey",
	...(api.model ? { models: [{ id: api.model }] } : { discovery: { type: "openai-models-list" } }),
} };
await write(home + "/broker/agent/models.yml", Bun.YAML.stringify(models, null, 2) + "\\n");
`;

function must(result: CommandResult, step: string): string {
	if (result.exitCode !== 0)
		throw new Error(`${step} failed: ${result.stderr.trim().slice(-1000) || `exit ${result.exitCode}`}`);
	return result.stdout;
}

/** Registers the API as gjc's `custom` provider, replacing an earlier one. Signed-in providers stay. */
export async function connectApi(runtime: GajaeRuntime, name: string, api: CustomApi): Promise<void> {
	assertCustomApi(api);
	const script = `set -eu\n${servicesScript}\nbun -e "$1"; restart_services`;
	must(await runtime.exec(name, ["sh", "-c", script, "sh", WRITE_API], JSON.stringify(api)), "connecting the API");
	if (api.model) await setModel(runtime, name, "gjc", `custom/${api.model}`);
}

/** What `setModel` accepts for this gajae: `provider/model` for gjc, the CLI's own ids for the others. */
export async function listModels(runtime: GajaeRuntime, name: string, engine: Engine): Promise<readonly string[]> {
	const ask = async (command: string) =>
		must(await runtime.exec(name, ["sh", "-c", `${GUEST_PATH}${command}`]), "listing models");
	if (engine === "claude") return await claudeRuntimeAdapter.listModels(() => Promise.reject(new Error("not needed")));
	if (engine === "codex") return parseCodexModels(await ask("codex debug models"));
	if (engine === "agy") return parseAgyModelsOutput(await ask("agy models"));
	const script = `home="$HOME/.gajaeway"
if [ -f "$home/secrets/custom-api-key" ]; then export GAJAE_CUSTOM_API_KEY="$(cat "$home/secrets/custom-api-key")"; fi
GJC_CODING_AGENT_DIR="$home/broker/agent" exec "$home/gjc/current/bin/gjc" --list-models`;
	return parseListModelsOutput(await ask(script));
}

/**
 * Changes the default model; without one, a CLI engine uses its own default. The
 * gateway reloads it without interrupting running turns.
 */
export async function setModel(runtime: GajaeRuntime, name: string, engine: Engine, model?: string): Promise<void> {
	if (engine === "gjc") {
		if (!model || !/^[!-~]+\/[!-~]+$/.test(model)) throw new Error("the model must look like provider/model");
	} else if (model !== undefined) {
		const error = cliModelSelectorError(engine, model);
		if (error) throw new Error(error);
	}
	// The bracket keeps the pattern from matching this shell's own command line.
	const script = `set -eu; umask 077; config="$HOME/.gajaeway/config.json"
jq --arg model "$1" 'if $model == "" then del(.model) else .model = $model end' "$config" > "$config.tmp"; mv "$config.tmp" "$config"
pkill -HUP -u "$(id -u)" -f '/gajaeway-[g]ateway daemon' || true`;
	must(await runtime.exec(name, ["sh", "-c", script, "sh", model ?? ""]), "choosing the model");
}
