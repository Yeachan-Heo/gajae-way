import { describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { GjcCliError } from "@gajae-gateway/subsession";
import { type GatewayConfig, loadConfig } from "../src/config";
import { MonitorRegistry } from "../src/monitors/registry";
import { GlobalGjcClient, parseListModelsOutput } from "../src/orchestrator/broker";
import { ModelNotSelectedError, ModelPartiallyAppliedError } from "../src/orchestrator/session-port";
import {
	applyModelCommand,
	commitModelChange,
	listModelChoices,
	ProviderModelCatalog,
	parseModelArgument,
} from "../src/server/model-command";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import type { GjcModelSelection } from "../src/store/groups/bindings";
import type { WriteTx } from "../src/store/tx";
import { attachTestBrokerOwnership, ScriptedSessionPort, sessionPortFromScript } from "./session-port.fake";

function store(initial?: GjcModelSelection) {
	let current = initial;
	const writes: GjcModelSelection[] = [];
	return {
		transaction: <T>(operation: (tx: WriteTx) => T) => operation(undefined as unknown as WriteTx),
		bindings: {
			modelGet: () => (current === undefined ? undefined : { selection: current }),
			modelSet: (_tx: WriteTx, _key: string, selection: GjcModelSelection) => {
				current = selection;
				writes.push(selection);
			},
			modelClear: (_tx: WriteTx) => {
				const had = current !== undefined;
				current = undefined;
				return had;
			},
		},
		writes,
		get current() {
			return current;
		},
	};
}

const CHANNEL = { platform: "discord" };
const OWNER_ID = "owner-1";
const OWNER_DM = { platform: "discord", kind: "dm", conversationId: "owner-dm", peerId: OWNER_ID } as const;

describe("parseModelArgument", () => {
	test("a bare name is a preset, a slashed name is an explicit selector", () => {
		expect(parseModelArgument("gpt-heavy")).toEqual({ preset: "gpt-heavy" });
		expect(parseModelArgument("z-ai/glm-5.3")).toBe("z-ai/glm-5.3");
	});

	test("prefixes force the interpretation", () => {
		expect(parseModelArgument("preset:frontier-heavy")).toEqual({ preset: "frontier-heavy" });
		// A provider selector with no slash would otherwise be read as a preset.
		expect(parseModelArgument("model:some-local-model")).toBe("some-local-model");
	});

	test("rejects empty and multi-token input", () => {
		expect(parseModelArgument("")).toEqual({ error: "empty selection" });
		expect(parseModelArgument("   ")).toEqual({ error: "empty selection" });
		expect(parseModelArgument("gpt heavy")).toEqual({ error: "a selection cannot contain spaces" });
	});

	test("rejects a bot mention", () => {
		expect(parseModelArgument("@gajae_way_bot")).toEqual({ error: "a mention is not a model selection" });
	});
});

describe("/model show", () => {
	test("reports the conversation override and names it as such", () => {
		const s = store({ preset: "gpt-heavy" });
		const out = applyModelCommand("/model", "k", CHANNEL, s, "config-default");
		expect(out.text).toContain("preset gpt-heavy");
		expect(out.text).toContain("this conversation");
		expect(out.rebind).toBeUndefined();
	});

	test("falls back to the gateway default and says where it came from", () => {
		const out = applyModelCommand("/model show", "k", CHANNEL, store(), { preset: "frontier-default" });
		expect(out.text).toContain("preset frontier-default");
		expect(out.text).toContain("gateway default");
	});

	test("reports gjc's own default when nothing is configured", () => {
		const out = applyModelCommand("/model", "k", CHANNEL, store(), undefined);
		expect(out.text).toContain("gjc default");
	});

	test("reports agy's own default when agy is active and nothing is configured", () => {
		const out = applyModelCommand("/model", "k", CHANNEL, store(), undefined, undefined, "agy");
		expect(out.text).toContain("agy default");
		expect(out.text).not.toContain("gjc default");
	});
});

describe("/model set", () => {
	test("returns a same-session rebind intent and stores nothing until it is committed", () => {
		const s = store();
		const out = applyModelCommand("/model set gpt-heavy", "k", CHANNEL, s, undefined, "owner-1");
		expect(s.writes).toHaveLength(0);
		expect(out.rebind).toEqual({ kind: "set", selection: { preset: "gpt-heavy" }, setBy: "owner-1" });
		expect(out.text).toContain("same session");
		commitModelChange(s, "k", out.rebind!);
		expect(s.current).toEqual({ preset: "gpt-heavy" });
	});

	test("accepts the bare form without the set keyword", () => {
		const s = store();
		const out = applyModelCommand("/model glm-gpt", "k", CHANNEL, s, undefined);
		expect(out.rebind).toEqual({ kind: "set", selection: { preset: "glm-gpt" } });
	});

	test("a bad selection changes nothing and explains the usage", () => {
		const s = store({ preset: "gpt-heavy" });
		const out = applyModelCommand("/model set two words", "k", CHANNEL, s, undefined);
		expect(s.writes).toHaveLength(0);
		expect(s.current).toEqual({ preset: "gpt-heavy" });
		expect(out.rebind).toBeUndefined();
		expect(out.text).toContain("/model set");
	});

	test("a Telegram bot mention is refused before it can reach gjc", () => {
		const s = store({ preset: "gpt-heavy" });
		const out = applyModelCommand("/model @gajae_way_bot", "k", CHANNEL, s, undefined);
		expect(s.writes).toHaveLength(0);
		expect(out.rebind).toBeUndefined();
		expect(out.text).toContain("a mention is not a model selection");
	});

	test("replaces an existing override rather than stacking", () => {
		const s = store({ preset: "glm-gpt" });
		const out = applyModelCommand("/model set frontier-heavy", "k", CHANNEL, s, undefined);
		commitModelChange(s, "k", out.rebind!);
		expect(s.current).toEqual({ preset: "frontier-heavy" });
	});
});

describe("/model clear", () => {
	test("returns a clear rebind intent and removes the override only when committed", () => {
		const s = store({ preset: "gpt-heavy" });
		const out = applyModelCommand("/model clear", "k", CHANNEL, s, "config-default");
		expect(s.current).toEqual({ preset: "gpt-heavy" });
		expect(out.rebind).toEqual({ kind: "clear" });
		expect(out.text).toContain("config-default");
		expect(out.text).toContain("same session");
		commitModelChange(s, "k", out.rebind!);
		expect(s.current).toBeUndefined();
	});

	test("does not erase a live override when no concrete default can be applied", () => {
		const s = store({ preset: "gpt-heavy" });
		const out = applyModelCommand("/model clear", "k", CHANNEL, s, undefined);
		expect(s.current).toEqual({ preset: "gpt-heavy" });
		expect(out.rebind).toBeUndefined();
		expect(out.text).toContain("cannot live-clear");
	});

	test("clearing nothing does not claim a reset that did not happen", () => {
		const out = applyModelCommand("/model clear", "k", CHANNEL, store(), undefined);
		expect(out.rebind).toBeUndefined();
		expect(out.text).toContain("no conversation override");
	});

	test("agy clears an override to its engine default without a gateway model", () => {
		const s = store({ preset: "gpt-heavy" });
		const out = applyModelCommand("/model clear", "k", CHANNEL, s, undefined, undefined, "agy");
		expect(out.rebind).toEqual({ kind: "clear" });
		expect(out.text).toContain("cleared this conversation's override");
		expect(out.text).toContain("agy default");
		expect(out.text).not.toContain("cannot live-clear");
		commitModelChange(s, "k", out.rebind!);
		expect(s.current).toBeUndefined();
		const shown = applyModelCommand("/model show", "k", CHANNEL, s, undefined, undefined, "agy");
		expect(shown.text).toContain("agy default");
		expect(shown.text).not.toContain("gpt-heavy");
	});
});

describe("listModelChoices", () => {
	test("lists models.yml profile names plus the configured selector, sorted and deduped", async () => {
		const agentDir = await mkdtemp(join(tmpdir(), "gajaeway-model-choices-"));
		try {
			await Bun.write(
				join(agentDir, "models.yml"),
				[
					"providers:",
					"  local:",
					"    baseUrl: http://127.0.0.1",
					"profiles:",
					"  gpt-heavy:",
					"    model_mapping: { default: a/b }",
					"  frontier-default:",
					"    model_mapping: { default: c/d }",
					'  "has space":',
					"    model_mapping: { default: e/f }",
				].join("\n"),
			);
			expect(await listModelChoices(agentDir, { preset: "gpt-heavy" })).toEqual(["frontier-default", "gpt-heavy"]);
			expect(await listModelChoices(agentDir, "z-ai/glm-5.3")).toEqual([
				"frontier-default",
				"gpt-heavy",
				"z-ai/glm-5.3",
			]);
		} finally {
			await rm(agentDir, { recursive: true, force: true });
		}
	});

	test("fails soft on a missing, unparseable or profile-less models file", async () => {
		const agentDir = await mkdtemp(join(tmpdir(), "gajaeway-model-choices-"));
		try {
			expect(await listModelChoices(agentDir, undefined)).toEqual([]);
			expect(await listModelChoices(undefined, { preset: "base" })).toEqual(["base"]);
			await Bun.write(join(agentDir, "models.yml"), "profiles: [unterminated");
			expect(await listModelChoices(agentDir, { preset: "base" })).toEqual(["base"]);
			await Bun.write(join(agentDir, "models.yml"), "profiles:\n  - not-a-map\n");
			expect(await listModelChoices(agentDir, undefined)).toEqual([]);
		} finally {
			await rm(agentDir, { recursive: true, force: true });
		}
	});

	test("appends gjc-listed provider models after the named choices, deduped and sorted", async () => {
		const agentDir = await mkdtemp(join(tmpdir(), "gajaeway-model-choices-"));
		try {
			await Bun.write(
				join(agentDir, "models.yml"),
				["profiles:", "  zeta-preset:", "    model_mapping: { default: a/b }"].join("\n"),
			);
			const providerModels = [
				"xai/grok-4.7",
				"openai-codex/gpt-6-luna",
				"xai/grok-4.7",
				"z-ai/glm-5.3",
				"",
				"bad provider/model",
				"google-antigravity/gemini-4-pro",
			];
			// Named choices lead even when a provider id sorts before them, so an
			// empty query keeps presets inside Discord's 25-choice window.
			expect(await listModelChoices(agentDir, "z-ai/glm-5.3", providerModels)).toEqual([
				"z-ai/glm-5.3",
				"zeta-preset",
				"google-antigravity/gemini-4-pro",
				"openai-codex/gpt-6-luna",
				"xai/grok-4.7",
			]);
			// No provider listing keeps the pre-existing result exactly.
			expect(await listModelChoices(agentDir, "z-ai/glm-5.3")).toEqual(["z-ai/glm-5.3", "zeta-preset"]);
			expect(await listModelChoices(agentDir, "z-ai/glm-5.3", [])).toEqual(["z-ai/glm-5.3", "zeta-preset"]);
		} finally {
			await rm(agentDir, { recursive: true, force: true });
		}
	});

	test("still offers provider models when models.yml is missing or malformed", async () => {
		const agentDir = await mkdtemp(join(tmpdir(), "gajaeway-model-choices-"));
		try {
			expect(await listModelChoices(agentDir, undefined, ["xai/grok-4.7"])).toEqual(["xai/grok-4.7"]);
			await Bun.write(join(agentDir, "models.yml"), "profiles: [unterminated");
			expect(await listModelChoices(agentDir, { preset: "base" }, ["xai/grok-4.7"])).toEqual(["base", "xai/grok-4.7"]);
			expect(await listModelChoices(undefined, undefined, ["xai/grok-4.7"])).toEqual(["xai/grok-4.7"]);
		} finally {
			await rm(agentDir, { recursive: true, force: true });
		}
	});
});

// Shape of `gjc --list-models` (0.18.12). Every provider row gjc prints is
// taken as-is, with no gateway-side provider filtering; the canonical table is
// a second view of the same models and is ignored.
const LIST_MODELS_STDOUT = [
	"Canonical models",
	"canonical    selected                 variants  context  max-out",
	"grok-4.7     xai/grok-4.7             2         2M       64K    ",
	"",
	"Provider models",
	"provider            model                 context  max-out  thinking          images",
	"openai-codex        gpt-6-luna            400K     128K     low,medium,high   yes   ",
	"xai                 grok-4.7              2M       64K      low,medium,high   yes   ",
	"amazon-bedrock      anthropic.claude-3-5-haiku-20241022-v1:0  200K  8.2K  -  yes",
	"",
].join("\n");

describe("parseListModelsOutput", () => {
	test("reads provider/model ids from the provider table only", () => {
		expect(parseListModelsOutput(LIST_MODELS_STDOUT)).toEqual([
			"openai-codex/gpt-6-luna",
			"xai/grok-4.7",
			"amazon-bedrock/anthropic.claude-3-5-haiku-20241022-v1:0",
		]);
	});

	test("yields nothing when gjc has no available models or the table layout changed", () => {
		expect(parseListModelsOutput("No models available. Set API keys in environment variables.\n")).toEqual([]);
		expect(parseListModelsOutput('No models matching "zzz"\n')).toEqual([]);
		expect(parseListModelsOutput("Provider models\nname  id\nxai  grok-4.7\n")).toEqual([]);
		expect(parseListModelsOutput("")).toEqual([]);
	});
});

describe("GlobalGjcClient.listAvailableModels", () => {
	test("runs gjc --list-models as background work and parses the provider table", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-list-models-"));
		const calls: Array<{ args: readonly string[]; priority?: string }> = [];
		let result = { exitCode: 0, stdout: LIST_MODELS_STDOUT, stderr: "" };
		try {
			const broker = new GlobalGjcClient({
				executable: "/fake/gjc",
				agentDir: join(home, "agent"),
				cwd: home,
				command: async (args, options) => {
					calls.push({ args, priority: options?.priority });
					return result;
				},
			});
			expect(await broker.listAvailableModels()).toEqual([
				"openai-codex/gpt-6-luna",
				"xai/grok-4.7",
				"amazon-bedrock/anthropic.claude-3-5-haiku-20241022-v1:0",
			]);
			expect(calls).toEqual([{ args: ["--list-models"], priority: "background" }]);
			result = { exitCode: 1, stdout: "", stderr: "boom" };
			await expect(broker.listAvailableModels()).rejects.toThrow("gjc --list-models exited 1");
		} finally {
			await rm(home, { recursive: true, force: true });
		}
	});
});

describe("ProviderModelCatalog", () => {
	function clock(start = 1_000) {
		let at = start;
		return { now: () => at, advance: (ms: number) => (at += ms) };
	}

	test("serves a fresh listing from memory and shares one in-flight load", async () => {
		const time = clock();
		let loads = 0;
		const catalog = new ProviderModelCatalog(
			async () => {
				loads++;
				return ["xai/grok-4.7"];
			},
			{ ttlMs: 1_000, now: time.now },
		);
		expect(await Promise.all([catalog.list(), catalog.list(), catalog.list()])).toEqual([
			["xai/grok-4.7"],
			["xai/grok-4.7"],
			["xai/grok-4.7"],
		]);
		time.advance(999);
		expect(await catalog.list()).toEqual(["xai/grok-4.7"]);
		expect(loads).toBe(1);
	});

	test("answers stale while it refreshes after the TTL", async () => {
		const time = clock();
		let next = ["xai/grok-4.7"];
		let loads = 0;
		const catalog = new ProviderModelCatalog(
			async () => {
				loads++;
				return next;
			},
			{ ttlMs: 1_000, now: time.now },
		);
		expect(await catalog.list()).toEqual(["xai/grok-4.7"]);
		next = ["xai/grok-4.7", "xai/grok-5"];
		time.advance(1_000);
		expect(await catalog.list()).toEqual(["xai/grok-4.7"]);
		await Bun.sleep(1);
		expect(await catalog.list()).toEqual(["xai/grok-4.7", "xai/grok-5"]);
		expect(loads).toBe(2);
	});

	test("a cold listing slower than the wait answers empty, then lands for the next call", async () => {
		let release: ((models: readonly string[]) => void) | undefined;
		const catalog = new ProviderModelCatalog(
			() =>
				new Promise<readonly string[]>((resolve) => {
					release = resolve;
				}),
			{ waitMs: 5 },
		);
		expect(await catalog.list()).toEqual([]);
		release?.(["xai/grok-4.7"]);
		await Bun.sleep(1);
		expect(await catalog.list()).toEqual(["xai/grok-4.7"]);
	});

	test("fails soft: errors log, back off, and keep the last good listing", async () => {
		const time = clock();
		const logs: string[] = [];
		let loads = 0;
		let fail = true;
		const catalog = new ProviderModelCatalog(
			async () => {
				loads++;
				if (fail) throw new Error("gjc --list-models exited 1");
				return ["xai/grok-4.7"];
			},
			{ ttlMs: 1_000, retryMs: 100, now: time.now, log: (line) => logs.push(line) },
		);
		expect(await catalog.list()).toEqual([]);
		expect(logs).toEqual(["model_choices_provider_list_failed reason=gjc --list-models exited 1"]);
		// Inside the retry window a broken gjc is not respawned per keystroke.
		time.advance(99);
		expect(await catalog.list()).toEqual([]);
		expect(loads).toBe(1);
		fail = false;
		time.advance(1);
		expect(await catalog.list()).toEqual(["xai/grok-4.7"]);
		fail = true;
		time.advance(1_000);
		expect(await catalog.list()).toEqual(["xai/grok-4.7"]);
		await Bun.sleep(1);
		expect(await catalog.list()).toEqual(["xai/grok-4.7"]);
		expect(loads).toBe(3);
	});

	test("a loader that throws synchronously is contained", async () => {
		const logs: string[] = [];
		const catalog = new ProviderModelCatalog(
			() => {
				throw new Error("listAvailableModels is not a function");
			},
			{ log: (line) => logs.push(line) },
		);
		expect(await catalog.list()).toEqual([]);
		expect(logs).toHaveLength(1);
	});
});

async function waitFor(predicate: () => boolean, message: string): Promise<void> {
	for (let attempt = 0; attempt < 300; attempt++) {
		if (predicate()) return;
		await Bun.sleep(5);
	}
	expect(predicate(), message).toBe(true);
}

async function connect(
	socketPath: string,
): Promise<{ send(value: unknown): void; close(): void; frames: Array<Record<string, unknown>> }> {
	const frames: Array<Record<string, unknown>> = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			data(_socket, chunk) {
				buffered += chunk.toString();
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) if (line.trim()) frames.push(JSON.parse(line));
			},
		},
	});
	return { send: (value) => socket.write(`${JSON.stringify(value)}\n`), close: () => socket.end(), frames };
}

test("/model live-rebind keeps the session transcript and applies the new model to the next persistent turn", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-model-rebind-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		model: { preset: "base" },
		serviceTier: "priority",
		ownerTarget: { origin: OWNER_DM },
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	let server: GatewayServer | undefined;
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	const logs: string[] = [];
	const previousInfo = console.info;
	console.info = (...values: unknown[]) => logs.push(values.map((value) => String(value)).join(" "));
	try {
		server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await Bun.sleep(5);
		// Autocomplete source over the socket: no broker agent dir here, so only the
		// configured selector is offered.
		client.send({
			v: "0.1",
			type: "request",
			id: "choices",
			verb: "session.modelChoices",
			params: { authorId: OWNER_ID },
		});
		const choicesClient = client;
		await waitFor(
			() => choicesClient.frames.some((frame) => frame.id === "choices"),
			"session.modelChoices did not answer",
		);
		expect(client.frames.find((frame) => frame.id === "choices")).toMatchObject({
			type: "response",
			result: { choices: ["base"] },
		});
		const origin = { platform: "loopback", kind: "loopback", conversationId: "model" };
		client.send({
			v: "0.1",
			type: "request",
			id: "first",
			verb: "chat.send",
			params: { origin, messageId: "m-1", text: "first" },
		});
		await waitFor(() => port.sends.length === 1, "first persistent turn did not start");
		const first = port.sends[0]!;
		expect(port.serviceTiers).toEqual([
			{ sessionId: first.sessionId, repo: join(home, "workspace"), tier: "priority" },
		]);
		port.complete(first.opRef, "first transcript");
		await waitFor(
			() => port.transcript(first.sessionId).includes("first transcript"),
			"first transcript was not retained",
		);

		client.send({
			v: "0.1",
			type: "request",
			id: "model",
			verb: "chat.send",
			params: { origin, text: "/model set next" },
		});
		await waitFor(
			() =>
				port.models.some(
					(entry) => entry.selection && typeof entry.selection !== "string" && entry.selection.preset === "next",
				),
			"live model.set was not issued",
		);
		expect(database.bindings.getSessionRecord("loopback/loopback/model")).toMatchObject({
			epoch: 0,
			sessionId: first.sessionId,
		});
		expect(port.transcript(first.sessionId)).toContain("first transcript");
		expect(
			logs.some((line) =>
				line.includes(
					`persona_model origin=loopback/loopback/model epoch=0 session=${first.sessionId} effective=preset:next changed=true source=/model`,
				),
			),
		).toBe(true);

		client.send({
			v: "0.1",
			type: "request",
			id: "second",
			verb: "chat.send",
			params: { origin, messageId: "m-2", text: "second" },
		});
		await waitFor(() => port.sends.length === 2, "next persistent turn did not start");
		const second = port.sends[1]!;
		expect(second.sessionId).toBe(first.sessionId);
		expect(second.model).toBeUndefined();
		expect(port.models.at(-1)).toMatchObject({ sessionId: first.sessionId, selection: { preset: "next" } });
		expect(port.serviceTiers).toHaveLength(1);
		port.complete(second.opRef, "second transcript");
		client.send({
			v: "0.1",
			type: "request",
			id: "clear",
			verb: "chat.send",
			params: { origin, text: "/model clear" },
		});
		await waitFor(() => {
			const selection = port.models.at(-1)?.selection;
			return typeof selection !== "string" && selection?.preset === "base";
		}, "clearing the override did not restore the configured model on the same session");
		client.send({
			v: "0.1",
			type: "request",
			id: "third",
			verb: "chat.send",
			params: { origin, messageId: "m-3", text: "third" },
		});
		await waitFor(() => port.sends.length === 3, "cleared-model persistent turn did not start");
		expect(port.sends[2]?.sessionId).toBe(first.sessionId);
		port.complete(port.sends[2]!.opRef, "third transcript");
	} finally {
		client?.close();
		try {
			await server?.stop();
		} finally {
			console.info = previousInfo;
			if (!server) database.close();
			await rm(home, { recursive: true, force: true });
		}
	}
});

/** gjc 0.21's answer to `model.profile.set` with an unknown preset (2026-11-20 Telegram incident). */
const UNKNOWN_PRESET_REFUSAL = {
	code: "usage",
	category: "usage",
	message: "The command arguments are invalid. See /Users/someone/.gjc/agent/models.yml",
	retryability: "no",
	outcomeCertainty: "not-applied",
	references: [],
};

/** A loopback gateway whose session port answers `setModel` through `answer` before the scripted fake. */
async function withLoopbackModelGateway(
	answer: (selection: GjcModelSelection) => Promise<void>,
	body: (h: {
		port: ScriptedSessionPort;
		database: Store;
		request: (id: string, text: string, messageId?: string) => void;
		send: (value: unknown) => void;
		frames: Array<Record<string, unknown>>;
		reply: (id: string) => Promise<string>;
		logs: string[];
	}) => Promise<void>,
	options: {
		readonly engine?: "gjc" | "agy";
		readonly model?: GjcModelSelection | null;
	} = {},
): Promise<void> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-model-refused-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		...(options.engine ? { engine: options.engine } : {}),
		...(options.model === null ? {} : { model: options.model ?? { preset: "base" } }),
		ownerTarget: { origin: OWNER_DM },
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	const setModel = port.setModel.bind(port);
	port.setModel = async (input) => {
		await answer(input.selection);
		return await setModel(input);
	};
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	let server: GatewayServer | undefined;
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	const logs: string[] = [];
	const previous = { info: console.info, error: console.error, warn: console.warn };
	const capture = (...values: unknown[]) => logs.push(values.map((value) => String(value)).join(" "));
	console.info = capture;
	console.error = capture;
	console.warn = capture;
	try {
		server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database.close() });
		const connected = await connect(config.socketPath);
		client = connected;
		connected.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await Bun.sleep(5);
		const origin = { platform: "loopback", kind: "loopback", conversationId: "model" };
		await body({
			port,
			database,
			frames: connected.frames,
			logs,
			send: (value) => connected.send(value),
			request: (id, text, messageId) =>
				connected.send({
					v: "0.1",
					type: "request",
					id,
					verb: "chat.send",
					params: { origin, text, ...(messageId ? { messageId } : {}) },
				}),
			reply: async (id) => {
				await waitFor(
					() => connected.frames.some((frame) => frame.id === id && frame.event === "chat.message"),
					`no chat reply to ${id}`,
				);
				return (
					connected.frames.find((frame) => frame.id === id && frame.event === "chat.message") as {
						payload: { text: string };
					}
				).payload.text;
			},
		});
	} finally {
		client?.close();
		try {
			await server?.stop();
		} finally {
			Object.assign(console, previous);
			if (!server) database.close();
			await rm(home, { recursive: true, force: true });
		}
	}
}

const MODEL_KEY = "loopback/loopback/model";

test("/model clear under agy with no gateway model clears the override and session binding", async () => {
	await withLoopbackModelGateway(
		async () => {},
		async ({ port, database, request, reply }) => {
			database.transaction((tx) => database.bindings.modelSet(tx, MODEL_KEY, { preset: "gpt-heavy" }, "owner"));
			request("clear", "/model clear");
			const text = await reply("clear");
			expect(text).toContain("cleared this conversation's override");
			expect(text).toContain("agy default");
			expect(database.bindings.modelGet(MODEL_KEY)).toBeUndefined();
			expect(port.clearedModels).toHaveLength(1);
			request("show", "/model");
			const shown = await reply("show");
			expect(shown).toContain("agy default");
			expect(shown).not.toContain("gpt-heavy");
			request("turn", "hello", "m-1");
			await waitFor(() => port.sends.length === 1, "cleared-model agy turn did not start");
			expect(port.models).toEqual([]);
			port.complete(port.sends[0]!.opRef, "hello back");
		},
		{ engine: "agy", model: null },
	);
});

test("/model with a selection gjc permanently refuses is answered, keeps the stored override, and later turns stay on it", async () => {
	await withLoopbackModelGateway(
		async (selection) => {
			if (typeof selection !== "string" && selection.preset === "bogus")
				throw new GjcCliError(
					`gjc sdk model.profile.set reported failure: ${JSON.stringify(UNKNOWN_PRESET_REFUSAL)}`,
					0,
					"",
					UNKNOWN_PRESET_REFUSAL,
				);
		},
		async ({ port, database, request, frames, reply, logs }) => {
			request("good", "/model set good");
			expect(await reply("good")).toContain("model set to **preset good**");
			expect(database.bindings.modelGet(MODEL_KEY)?.selection).toEqual({ preset: "good" });

			request("bogus", "/model bogus");
			const text = await reply("bogus");
			// Answered, not failed: an adapter must not replay this message forever.
			expect(frames.find((frame) => frame.id === "bogus" && frame.type === "response")).toMatchObject({
				result: { engaged: true },
			});
			expect(text).toContain("could not set the model to **preset bogus**: gjc refused it (usage)");
			// gjc's prose (paths, URLs) never reaches the chat.
			expect(text).not.toContain("/Users/");
			expect(text).not.toContain("arguments are invalid");
			expect(database.bindings.modelGet(MODEL_KEY)?.selection).toEqual({ preset: "good" });
			expect(logs.some((line) => line.startsWith(`persona_model_refused origin=${MODEL_KEY}`))).toBe(true);
			expect(logs.some((line) => line.includes("/Users/someone"))).toBe(false);

			request("turn", "hello", "m-1");
			await waitFor(() => port.sends.length === 1, "the next turn did not start");
			port.complete(port.sends[0]!.opRef, "hello back");
			// Bind on the gateway default, then the accepted override; the refused one never reached the cache.
			expect(port.models.map((entry) => entry.selection)).toEqual([{ preset: "base" }, { preset: "good" }]);
		},
	);
});

test("/model with an uncertain gjc failure fails the request so the adapter retries, and stores nothing", async () => {
	await withLoopbackModelGateway(
		async (selection) => {
			if (typeof selection !== "string" && selection.preset === "flaky")
				throw new GjcCliError("gjc sdk model.profile.set reported failure", 0, "", {
					code: "operation_failed",
					retryability: "unknown",
					outcomeCertainty: "unknown",
				});
		},
		async ({ database, request, frames }) => {
			request("flaky", "/model flaky");
			await waitFor(() => frames.some((frame) => frame.id === "flaky"), "no answer to the uncertain failure");
			expect(frames.find((frame) => frame.id === "flaky")).toMatchObject({ type: "error" });
			expect(database.bindings.modelGet(MODEL_KEY)).toBeUndefined();
		},
	);
});

test("/model clear sent while an earlier /model set is still applying waits for it and clears it", async () => {
	let release: () => void = () => {};
	const held = new Promise<void>((resolve) => {
		release = resolve;
	});
	let entered = false;
	await withLoopbackModelGateway(
		async (selection) => {
			if (typeof selection !== "string" && selection.preset === "slow") {
				entered = true;
				await held;
			}
		},
		async ({ port, database, request, reply, send, frames }) => {
			try {
				request("set", "/model set slow");
				await waitFor(() => entered, "set did not reach gjc");
				request("clear", "/model clear");
				// Frames are handled in order: once this answers, the clear request is in flight behind the held set.
				send({ v: "0.1", type: "request", id: "fence", verb: "gateway.status", params: {} });
				await waitFor(() => frames.some((frame) => frame.id === "fence"), "status fence did not answer");
				expect(frames.some((frame) => frame.id === "clear")).toBe(false);
			} finally {
				release();
			}
			expect(await reply("set")).toContain("model set to **preset slow**");
			expect(await reply("clear")).toContain("cleared this conversation's override");
			expect(database.bindings.modelGet(MODEL_KEY)).toBeUndefined();
			expect(port.models.map((entry) => entry.selection)).toEqual([
				{ preset: "base" },
				{ preset: "slow" },
				{ preset: "base" },
			]);
		},
	);
});

test("/model whose thinking level gjc refuses after switching the model is answered, stores nothing, and the next turn re-applies the stored model", async () => {
	await withLoopbackModelGateway(
		async (selection) => {
			if (selection === "provider/model:max") throw new ModelPartiallyAppliedError("usage");
		},
		async ({ port, database, request, reply }) => {
			request("good", "/model set good");
			expect(await reply("good")).toContain("model set to **preset good**");
			request("partial", "/model provider/model:max");
			expect(await reply("partial")).toContain("refused its thinking level (usage)");
			expect(database.bindings.modelGet(MODEL_KEY)?.selection).toEqual({ preset: "good" });
			request("turn", "hello", "m-1");
			await waitFor(() => port.sends.length === 1, "the next turn did not start");
			port.complete(port.sends[0]!.opRef, "hello back");
			// The partial change dropped the cache, so the stored override is sent again before the turn.
			expect(port.models.map((entry) => entry.selection)).toEqual([
				{ preset: "base" },
				{ preset: "good" },
				{ preset: "good" },
			]);
		},
	);
});

test("/model on a session the broker no longer hosts is answered, records nothing, and the next request is served", async () => {
	await withLoopbackModelGateway(
		async (selection) => {
			if (typeof selection !== "string" && selection.preset === "gone")
				throw new GjcCliError("gjc sdk model.profile.set reported failure", 0, "", { code: "endpoint_stale" });
		},
		async ({ database, request, reply, frames }) => {
			request("gone", "/model set gone");
			const text = await reply("gone");
			expect(text).toContain("session is no longer running (session_unavailable)");
			// A refusal-paused conversation does not reopen on a plain message; /new is the way out.
			expect(text).toContain("`/new` starts a fresh session");
			expect(frames.find((frame) => frame.id === "gone" && frame.type === "response")).toMatchObject({
				result: { engaged: true },
			});
			expect(database.bindings.modelGet(MODEL_KEY)).toBeUndefined();
			request("show", "/model");
			expect(await reply("show")).toContain("gateway default");
		},
	);
});

test("/model on a conversation whose session cannot open with the gateway default is answered and later messages still flow", async () => {
	await withLoopbackModelGateway(
		async () => {},
		async ({ port, database, request, reply }) => {
			const bind = port.bind.bind(port);
			let failBind = true;
			port.bind = async (input) => {
				if (failBind)
					throw new GjcCliError('gjc sdk session.create rejected unknown model "base"', 0, "", {
						code: "model_not_found",
						message: 'Model "base" not found',
					});
				return await bind(input);
			};
			request("set", "/model set good");
			const text = await reply("set");
			expect(text).toContain("gjc does not know the gateway's default model (model_not_found)");
			expect(database.bindings.modelGet(MODEL_KEY)).toBeUndefined();
			expect(port.models).toEqual([]);
			failBind = false;
			request("retry", "/model set good");
			expect(await reply("retry")).toContain("model set to **preset good**");
			expect(database.bindings.modelGet(MODEL_KEY)?.selection).toEqual({ preset: "good" });
		},
	);
});

/** Starts a gateway owned by OWNER_ID and hands a negotiated client to `body`. */
async function withModelGateway<T>(
	body: (client: Awaited<ReturnType<typeof connect>>, database: Store) => Promise<T>,
	options: {
		readonly listProviderModels?: () => Promise<readonly string[]>;
		readonly channels?: GatewayConfig["channels"];
	} = {},
): Promise<T> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-model-choices-server-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		logVerbosity: "info",
		model: { preset: "base" },
		ownerTarget: { origin: OWNER_DM },
		...(options.channels ? { channels: options.channels } : {}),
	};
	const database = await Store.open(config.dbPath);
	const port = new ScriptedSessionPort();
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	let server: GatewayServer | undefined;
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({
			config,
			database,
			sessionPort: port,
			onStop: () => database.close(),
			...(options.listProviderModels ? { listProviderModels: options.listProviderModels } : {}),
		});
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		await Bun.sleep(5);
		return await body(client, database);
	} finally {
		client?.close();
		try {
			await server?.stop();
		} finally {
			if (!server) database.close();
			await rm(home, { recursive: true, force: true });
		}
	}
}

/** Sends one request and waits for its response frame. */
async function requestOverSocket(
	client: Awaited<ReturnType<typeof connect>>,
	id: string,
	verb: string,
	params?: unknown,
): Promise<Record<string, unknown>> {
	client.send({ v: "0.1", type: "request", id, verb, ...(params === undefined ? {} : { params }) });
	await waitFor(
		() => client.frames.some((frame) => frame.id === id && frame.type !== "event"),
		`${verb} ${id} did not answer`,
	);
	return client.frames.find((frame) => frame.id === id && frame.type !== "event") as Record<string, unknown>;
}

/** Starts a gateway with the given provider listing and reads `session.modelChoices` once as `authorId`. */
async function modelChoicesOverSocket(
	listProviderModels: () => Promise<readonly string[]>,
	/** `null` sends no params at all. */
	authorId: string | null = OWNER_ID,
): Promise<unknown> {
	return await withModelGateway(
		(client) =>
			requestOverSocket(client, "choices", "session.modelChoices", authorId === null ? undefined : { authorId }),
		{ listProviderModels },
	);
}

test("session.modelChoices appends gjc-listed provider models to the named choices", async () => {
	expect(await modelChoicesOverSocket(async () => ["xai/grok-4.7", "openai-codex/gpt-6-luna"])).toMatchObject({
		type: "response",
		result: { choices: ["base", "openai-codex/gpt-6-luna", "xai/grok-4.7"] },
	});
});

test("session.modelChoices keeps the named choices when the provider listing fails", async () => {
	const previousError = console.error;
	const errors: string[] = [];
	console.error = (...values: unknown[]) => errors.push(values.map((value) => String(value)).join(" "));
	try {
		expect(
			await modelChoicesOverSocket(async () => {
				throw new Error("gjc --list-models exited 1");
			}),
		).toMatchObject({ type: "response", result: { choices: ["base"] } });
	} finally {
		console.error = previousError;
	}
	expect(errors).toContain("model_choices_provider_list_failed reason=gjc --list-models exited 1");
});

test("#798 reload rebinds persisted default sessions without changing overrides or history", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-default-rebind-"));
	const agentDir = join(home, "agent");
	const writeConfig = (model: string) =>
		Bun.write(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, gjc: { agentDir }, model }));
	await writeConfig("provider/model-a");
	const config = await loadConfig({ home });
	const database = await Store.open(config.dbPath);
	const port = attachTestBrokerOwnership(database, new ScriptedSessionPort(), agentDir);
	let server: GatewayServer | undefined;
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		const inherited = { platform: "loopback", kind: "loopback", conversationId: "inherited" };
		const overridden = { platform: "loopback", kind: "loopback", conversationId: "overridden" };
		const fresh = { platform: "loopback", kind: "loopback", conversationId: "fresh" };
		database.transaction((tx) => database.bindings.modelSet(tx, "loopback/loopback/overridden", "provider/override"));
		for (const [id, origin] of [
			["first", inherited],
			["override-first", overridden],
		] as const) {
			await requestOverSocket(client, id, "chat.send", { origin, messageId: id, text: id });
		}
		await waitFor(() => port.sends.length === 2, "initial sessions did not start");
		const inheritedId = database.bindings.getSessionRecord("loopback/loopback/inherited")?.sessionId;
		const overriddenId = database.bindings.getSessionRecord("loopback/loopback/overridden")?.sessionId;
		if (!inheritedId || !overriddenId) throw new Error("initial session bindings were not recorded");
		const initial = [...port.sends];
		const initialModels = [...port.models];
		const overrideCalls = port.models.filter((entry) => entry.sessionId === overriddenId).length;
		await writeConfig("provider/model-b");
		expect(await requestOverSocket(client, "reload", "gateway.reloadConfig")).toMatchObject({
			result: { ok: true, changed: ["model"], restartRequired: [] },
		});
		// Reload never mutates a session during an accepted turn.
		expect(port.models).toEqual(initialModels);
		for (const turn of initial) port.complete(turn.opRef, "retained transcript");
		await waitFor(
			() => initial.every((turn) => database.inbox.turnRow(turn.opRef)?.turn_state === "done"),
			"initial sessions did not settle",
		);
		for (const [id, origin] of [
			["second", inherited],
			["override-second", overridden],
			["new", fresh],
		] as const) {
			await requestOverSocket(client, id, "chat.send", { origin, messageId: id, text: id });
		}
		await waitFor(() => port.sends.length === 5, "turns after reload did not start");
		expect(database.bindings.getSessionRecord("loopback/loopback/inherited")?.sessionId).toBe(inheritedId);
		expect(database.bindings.getSessionRecord("loopback/loopback/overridden")?.sessionId).toBe(overriddenId);
		expect(port.transcript(inheritedId)).toContain("retained transcript");
		expect(port.models.filter((entry) => entry.sessionId === inheritedId).at(-1)?.selection).toBe("provider/model-b");
		expect(port.models.filter((entry) => entry.sessionId === overriddenId)).toHaveLength(overrideCalls);
		expect(port.models.filter((entry) => entry.sessionId === overriddenId).at(-1)?.selection).toBe("provider/override");
		expect(port.binds.find((entry) => entry.originKey === "loopback/loopback/fresh")?.model).toBe("provider/model-b");
		for (const turn of port.sends.slice(2)) port.complete(turn.opRef, "done");
	} finally {
		client?.close();
		try {
			await server?.stop();
		} finally {
			if (!server) database.close();
			await rm(home, { recursive: true, force: true });
		}
	}
});

test("#798 reload retries a model-refused inherited turn without unpausing an override", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-default-refusal-"));
	const agentDir = join(home, "agent");
	const writeConfig = (model?: string) =>
		Bun.write(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, gjc: { agentDir }, model }));
	await writeConfig();
	const config = await loadConfig({ home });
	const database = await Store.open(config.dbPath);
	class RefusingPort extends ScriptedSessionPort {
		repaired = false;
		override async send(input: Parameters<ScriptedSessionPort["send"]>[0]) {
			if (!this.repaired) {
				this.sendAttempts.push(input);
				throw new ModelNotSelectedError(input.opRef);
			}
			return await super.send(input);
		}
	}
	const port = attachTestBrokerOwnership(database, new RefusingPort(), agentDir);
	let server: GatewayServer | undefined;
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		const inherited = { platform: "loopback", kind: "loopback", conversationId: "inherited-refusal" };
		const overridden = { platform: "loopback", kind: "loopback", conversationId: "overridden-refusal" };
		const inheritedKey = "loopback/loopback/inherited-refusal";
		const overriddenKey = "loopback/loopback/overridden-refusal";
		database.transaction((tx) => database.bindings.modelSet(tx, overriddenKey, "provider/override"));
		await requestOverSocket(client, "inherited-refusal", "chat.send", {
			origin: inherited,
			messageId: "inherited-refusal",
			text: "retry me",
		});
		await requestOverSocket(client, "override-refusal", "chat.send", {
			origin: overridden,
			messageId: "override-refusal",
			text: "stay paused",
		});
		await waitFor(
			() =>
				port.sendAttempts.length === 2 &&
				database.inbox.pendingOldest(inheritedKey)?.state === "pending" &&
				database.inbox.pendingOldest(overriddenKey)?.state === "pending",
			"both refusals were not durably requeued",
		);
		const sessionId = database.bindings.getSessionRecord(inheritedKey)?.sessionId;
		const overriddenId = database.bindings.getSessionRecord(overriddenKey)?.sessionId;
		if (!sessionId || !overriddenId) throw new Error("refused session bindings were not recorded");
		const overrideCalls = port.models.filter((entry) => entry.sessionId === overriddenId).length;
		port.repaired = true;
		await writeConfig("provider/repaired");
		expect(await requestOverSocket(client, "reload-refusal", "gateway.reloadConfig")).toMatchObject({
			result: { ok: true, changed: ["model"], restartRequired: [] },
		});
		await waitFor(() => port.sends.length === 1, "inherited refusal did not resume after reload");
		expect(port.sends[0]).toMatchObject({ sessionId, text: expect.stringContaining("retry me") });
		expect(port.models.filter((entry) => entry.sessionId === sessionId).at(-1)?.selection).toBe("provider/repaired");
		expect(port.models.filter((entry) => entry.sessionId === overriddenId)).toHaveLength(overrideCalls);
		await requestOverSocket(client, "override-later", "chat.send", {
			origin: overridden,
			messageId: "override-later",
			text: "still paused",
		});
		await waitFor(() => database.inbox.pendingCount(overriddenKey) === 2, "override messages were not queued");
		expect(port.sendAttempts).toHaveLength(3);
		expect(database.inbox.pendingOldest(overriddenKey)?.message_id).toBe("override-refusal");
		const resumed = port.sends[0];
		if (!resumed) throw new Error("resumed turn was not sent");
		port.complete(resumed.opRef, "done");
	} finally {
		client?.close();
		try {
			await server?.stop();
		} finally {
			if (!server) database.close();
			await rm(home, { recursive: true, force: true });
		}
	}
});

test("#798 reload updates monitor defaults while preserving per-monitor models", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-reload-"));
	const agentDir = join(home, "agent");
	const writeConfig = (model: string) =>
		Bun.write(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, gjc: { agentDir }, model }));
	await writeConfig("provider/model-a");
	const config = await loadConfig({ home });
	const database = await Store.open(config.dbPath);
	const port = attachTestBrokerOwnership(
		database,
		sessionPortFromScript({
			bind: async (origin) => ({ sessionId: origin }),
			respond: async (_id, prompt) => {
				const serialized = prompt.match(/\[.*\]$/s)?.[0];
				if (!serialized) throw new Error("monitor prompt has no event array");
				const events = JSON.parse(serialized) as Array<{ eventId: string }>;
				return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "ok", deliver: true })));
			},
		}),
		agentDir,
	);
	const registry = new MonitorRegistry(database);
	const inherited = registry.add({
		name: "inherited",
		trigger: { kind: "cron", schedule: "* * * * *" },
		eventTypes: ["inherit.tick"],
		burstPolicy: "serialize",
	});
	const overridden = registry.add({
		name: "overridden",
		trigger: { kind: "cron", schedule: "* * * * *" },
		eventTypes: ["override.tick"],
		burstPolicy: "serialize",
		model: "provider/override",
	});
	const bind = port.bind.bind(port);
	port.bind = async (input) => {
		const existing = database.bindings.getSessionRecord(input.originKey)?.sessionId;
		const result = await bind(input);
		return existing ? { ...result, startupModelApplied: false } : result;
	};
	const applied: Array<{ sessionId: string; selection: GjcModelSelection }> = [];
	const setModel = port.setModel.bind(port);
	port.setModel = async (input) => {
		applied.push({ sessionId: input.sessionId, selection: input.selection });
		return await setModel(input);
	};
	let server: GatewayServer | undefined;
	let client: Awaited<ReturnType<typeof connect>> | undefined;
	try {
		server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database.close() });
		client = await connect(config.socketPath);
		client.send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
		const monitorClient = client;
		const fire = async (id: string, monitorId: string) => {
			const response = await requestOverSocket(monitorClient, id, "monitor.test", { monitorId });
			const eventId = (response.result as { eventId: string }).eventId;
			await waitFor(() => database.monitors.authoredOutput(eventId) === "ok", `monitor ${id} did not finish`);
		};
		await fire("inherited-before", inherited.monitorId);
		await fire("override-before", overridden.monitorId);
		await writeConfig("provider/model-b");
		expect(await requestOverSocket(client, "reload-monitor", "gateway.reloadConfig")).toMatchObject({
			result: { ok: true, changed: ["model"], restartRequired: [] },
		});
		await fire("inherited-after", inherited.monitorId);
		await fire("override-after", overridden.monitorId);
		expect(port.binds.map((entry) => entry.model)).toEqual([
			"provider/model-a",
			"provider/override",
			"provider/model-b",
			"provider/override",
		]);
		expect(applied).toEqual([
			{ sessionId: `monitor/eventtype/inherit.tick/parent=${inherited.monitorId}`, selection: "provider/model-b" },
		]);
	} finally {
		client?.close();
		try {
			await server?.stop();
		} finally {
			if (!server) database.close();
			await rm(home, { recursive: true, force: true });
		}
	}
});

test("session.modelChoices lists nothing to anyone but the owner (#796)", async () => {
	let listed = 0;
	const listProviderModels = async () => {
		listed++;
		return ["xai/grok-4.7"];
	};
	expect(await modelChoicesOverSocket(listProviderModels, "member-1")).toMatchObject({
		type: "response",
		result: { choices: [] },
	});
	// An adapter that names nobody is not the owner either.
	expect(await modelChoicesOverSocket(listProviderModels, null)).toMatchObject({
		type: "response",
		result: { choices: [] },
	});
	expect(listed).toBe(0);
});

test("/model in a public channel is owner-only: a member's set/clear/show change and reveal nothing (#796)", async () => {
	const channels = { "discord:public": { engagement: "mention-open" as const } };
	const origin = { platform: "discord", kind: "channel", conversationId: "public" };
	const key = "discord/channel/public";
	const as = (authorId: string) => ({ mentioned: true, group: true, authorId });
	await withModelGateway(
		async (client, database) => {
			// The member is engagement-authorised here (mention-open), so only the
			// owner gate stands between them and the override.
			for (const [id, text] of [
				["member-set", "/model set frontier-heavy"],
				["member-show", "/model"],
				["member-clear", "/model clear"],
			] as const) {
				expect(
					await requestOverSocket(client, id, "chat.send", { origin, text, engagement: as("member-1") }),
				).toMatchObject({ type: "response", result: { turnId: null, engaged: false } });
			}
			expect(database.bindings.modelGet(key)).toBeUndefined();

			expect(
				await requestOverSocket(client, "owner-set", "chat.send", {
					origin,
					text: "/model set frontier-heavy",
					engagement: as(OWNER_ID),
				}),
			).toMatchObject({ type: "response", result: { engaged: true } });
			expect(database.bindings.modelGet(key)?.selection).toEqual({ preset: "frontier-heavy" });

			// A member's clear cannot undo the owner's choice either.
			await requestOverSocket(client, "member-clear-after", "chat.send", {
				origin,
				text: "/model clear",
				engagement: as("member-1"),
			});
			expect(database.bindings.modelGet(key)?.selection).toEqual({ preset: "frontier-heavy" });

			expect(
				await requestOverSocket(client, "owner-clear", "chat.send", {
					origin,
					text: "/model clear",
					engagement: as(OWNER_ID),
				}),
			).toMatchObject({ type: "response", result: { engaged: true } });
			expect(database.bindings.modelGet(key)).toBeUndefined();
			// Only the owner's two commands produced a channel post.
			const posts = client.frames.filter((frame) => frame.type === "event" && frame.event === "chat.message");
			expect(posts.map((frame) => (frame.payload as { text: string }).text)).toEqual([
				expect.stringContaining("model set to **preset frontier-heavy**"),
				expect.stringContaining("cleared this conversation's override"),
			]);
		},
		{ channels },
	);
});
