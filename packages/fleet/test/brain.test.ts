import { afterEach, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { assertCustomApi, type CustomApi, connectApi, listModels, setModel } from "../src/brain";
import type { GajaeRuntime } from "../src/runtime";

const API: CustomApi = { baseUrl: "https://llm.example.com/v1", format: "openai-completions", apiKey: "sk-test-key" };
const dirs: string[] = [];
afterEach(() => {
	for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function recorder(stdout = "") {
	const calls: { command: readonly string[]; stdin?: string }[] = [];
	const runtime = {
		exec: async (_name: string, command: readonly string[], stdin?: string) => {
			calls.push({ command, ...(stdin === undefined ? {} : { stdin }) });
			return { exitCode: 0, stdout, stderr: "" };
		},
	} as unknown as GajaeRuntime;
	return { calls, runtime };
}

test("an unusable API is refused without repeating the key", () => {
	assertCustomApi(API);
	expect(() => assertCustomApi({ ...API, baseUrl: "file:///etc/passwd" })).toThrow("http(s)");
	expect(() => assertCustomApi({ ...API, baseUrl: "https://user:pw@host/v1" })).toThrow("http(s)");
	expect(() => assertCustomApi({ ...API, apiKey: "sk-a\nEVIL=1" })).toThrow(/^the API key must be a single word$/);
	expect(() => assertCustomApi({ ...API, format: "anthropic-messages" })).toThrow("needs a model name");
});

test("the key travels on stdin only and a named model becomes the default", async () => {
	const { calls, runtime } = recorder();
	await connectApi(runtime, "red", { ...API, model: "big" });
	expect(calls[0]?.stdin).toContain("sk-test-key");
	for (const { command } of calls) expect(command.join(" ")).not.toContain("sk-test-key");
	expect(calls[1]?.command.at(-1)).toBe("custom/big");
});

test("the guest script keeps other providers and settings, and writes private files", async () => {
	const home = mkdtempSync(join(tmpdir(), "fleet-brain-"));
	dirs.push(home);
	const agent = join(home, ".gajaeway", "broker", "agent");
	mkdirSync(agent, { recursive: true });
	writeFileSync(join(agent, "models.yml"), "providers:\n  other:\n    baseUrl: https://other\n");
	writeFileSync(join(home, ".gajaeway", "broker.env"), "KEEP=1\nGAJAE_CUSTOM_API_KEY=old\n", { mode: 0o600 });
	const { calls, runtime } = recorder();
	await connectApi(runtime, "red", API);
	const child = Bun.spawn([process.execPath, "-e", calls[0]?.command.at(-1) ?? ""], {
		env: { ...process.env, HOME: home },
		stdin: new TextEncoder().encode(calls[0]?.stdin),
	});
	expect(await child.exited).toBe(0);
	const models = Bun.YAML.parse(readFileSync(join(agent, "models.yml"), "utf8")) as {
		providers: Record<string, Record<string, unknown>>;
	};
	expect(Object.keys(models.providers)).toEqual(["other", "custom"]);
	expect(models.providers.custom).toMatchObject({
		api: "openai-completions",
		discovery: { type: "openai-models-list" },
	});
	expect(JSON.stringify(models)).not.toContain("sk-test-key");
	const env = join(home, ".gajaeway", "broker.env");
	expect(readFileSync(env, "utf8")).toBe("KEEP=1\nGAJAE_CUSTOM_API_KEY=sk-test-key\n");
	expect(statSync(env).mode & 0o777).toBe(0o600);
	expect(statSync(join(home, ".gajaeway", "secrets", "custom-api-key")).mode & 0o777).toBe(0o600);
});

test("models are listed as provider/model and only such a selector can be chosen", async () => {
	const { runtime } = recorder(
		"Provider models\nprovider  model  context\ncustom    big    128K\nanthropic opus   1M\n\nx\n",
	);
	expect(await listModels(runtime, "red", "gjc")).toEqual(["custom/big", "anthropic/opus"]);
	await expect(setModel(runtime, "red", "gjc", "big")).rejects.toThrow("provider/model");
	await expect(setModel(runtime, "red", "gjc")).rejects.toThrow("provider/model");
});

test("the other engines list their own models and can go back to their default", async () => {
	const codex = recorder('{"models":[{"slug":"gpt-a","visibility":"list"},{"slug":"old","visibility":"hide"}]}');
	expect(await listModels(codex.runtime, "red", "codex")).toEqual(["gpt-a"]);
	const agy = recorder("Fetching available models...\ngemini-x-high\tGemini X (High)\n");
	expect(await listModels(agy.runtime, "red", "agy")).toEqual(["gemini-x-high"]);
	expect(await listModels(agy.runtime, "red", "claude")).toContain("opus");
	await setModel(codex.runtime, "red", "codex", "gpt-a");
	await setModel(codex.runtime, "red", "codex");
	expect(codex.calls.slice(-2).map(({ command }) => command.at(-1))).toEqual(["gpt-a", ""]);
	await expect(setModel(codex.runtime, "red", "codex", "anthropic/opus")).rejects.toThrow("another provider");
});
