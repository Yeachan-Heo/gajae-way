import { describe, expect, test } from "bun:test";
import {
	CLI_ENGINE_SPECS,
	cliModelSelectorError,
	parseCliEngineVersion,
	resolveGjcProfileForCliEngine,
	verifyCliEngineExecutable,
} from "../src/index";

const answering =
	(stdout: string, exitCode = 0) =>
	async () =>
		({ state: "answered", exitCode, stdout, stderr: "" }) as const;

describe("CLI engine executable verification", () => {
	test("accepts only the version line the engine's own CLI prints", () => {
		expect(parseCliEngineVersion("claude", "2.1.266 (Claude Code)\n")).toBe("2.1.266");
		expect(parseCliEngineVersion("codex", "codex-cli 0.153.4\n")).toBe("0.153.4");
		expect(parseCliEngineVersion("claude", "codex-cli 9.0.0\n")).toBeUndefined();
		expect(parseCliEngineVersion("codex", "2.1.266 (Claude Code)\n")).toBeUndefined();
		expect(parseCliEngineVersion("claude", "9.9.9\n")).toBeUndefined();
	});

	test("reports identity, version floor, exit status and timeout separately", async () => {
		const options = { timeoutMs: 100 };
		expect(await verifyCliEngineExecutable("codex", answering("codex-cli 0.153.4\n"), options)).toEqual({
			ok: true,
			version: "0.153.4",
		});
		expect(await verifyCliEngineExecutable("claude", answering("1.0.0 (Claude Code)\n"), options)).toMatchObject({
			ok: false,
			reason: "below-minimum",
			error: `requires claude >= ${CLI_ENGINE_SPECS.claude.minVersion}, found 1.0.0`,
		});
		expect(await verifyCliEngineExecutable("claude", answering("git version 9.0.0\n"), options)).toMatchObject({
			reason: "invalid-version",
		});
		expect(await verifyCliEngineExecutable("codex", answering("codex-cli 0.153.4\n", 1), options)).toMatchObject({
			reason: "invalid-version",
		});
		expect(await verifyCliEngineExecutable("codex", () => ({ state: "timeout" }), options)).toMatchObject({
			reason: "timeout",
		});
	});
});

describe("CLI engine model selectors", () => {
	test("accept bare ids and the engine's own providers, and reject other providers", () => {
		for (const selector of ["opus", "claude-opus-5-5:high", "anthropic/claude-opus-5-5:xhigh"])
			expect(cliModelSelectorError("claude", selector)).toBeUndefined();
		for (const selector of ["gpt-6-astra", "openai-codex/gpt-6-astra:high", "openai/gpt-6-astra"])
			expect(cliModelSelectorError("codex", selector)).toBeUndefined();
		expect(cliModelSelectorError("claude", "openai/gpt-6-astra")).toContain("targets another provider");
		expect(cliModelSelectorError("codex", "anthropic/claude-opus-5-5")).toContain("targets another provider");
		expect(cliModelSelectorError("codex", "openai-codex/")).toContain("has no model id after openai-codex/");
		expect(cliModelSelectorError("claude", "--dangerously-skip-permissions")).toContain("not a valid claude model id");
	});

	test("reject :off where the CLI cannot turn thinking off", () => {
		expect(cliModelSelectorError("claude", "opus:off")).toContain("turns thinking off");
		expect(cliModelSelectorError("codex", "gpt-6-astra:off")).toContain("turns thinking off");
		expect(cliModelSelectorError("agy", "gemini-4-pro:off")).toBeUndefined();
	});

	test("resolve a GJC profile to the first default selector the engine can serve", () => {
		const profile = {
			model_mapping: { default: ["google-antigravity/gemini-4-pro", "openai-codex/gpt-6-luna:high", "anthropic/opus"] },
		};
		expect(resolveGjcProfileForCliEngine("codex", profile)).toEqual({ ok: true, selection: "gpt-6-luna:high" });
		expect(resolveGjcProfileForCliEngine("claude", profile)).toEqual({ ok: true, selection: "opus" });
		expect(
			resolveGjcProfileForCliEngine("claude", { model_mapping: { default: "openai-codex/gpt-6-luna" } }),
		).toMatchObject({ ok: false, error: expect.stringContaining("expected anthropic/<model>") });
	});
});
