import { describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { loadConfig } from "../src/config";
import { resolveGjcProfileToAgy, validateAgyModelSelection } from "../src/orchestrator/agy-profiles";
import { resolveAgyModelAndEffort } from "../src/orchestrator/agy-stream";

describe("agy profiles", () => {
	test("resolves a google-antigravity profile default into an agy model and effort", () => {
		const resolved = resolveGjcProfileToAgy({
			model_mapping: { default: "google-antigravity/gemini-4-pro:high" },
		});
		expect(resolved).toEqual({ ok: true, selection: "gemini-4-pro:high" });
		expect(
			resolveGjcProfileToAgy({
				model_mapping: { default: ["openai/gpt-6", "google-antigravity/gemini-4-pro:medium"] },
			}),
		).toEqual({ ok: true, selection: "gemini-4-pro:medium" });
		expect(resolveGjcProfileToAgy({ model_mapping: { default: "openai/gpt-6:high" } })).toMatchObject({
			ok: false,
		});
	});

	test("validates config and /model ingress: supported profiles resolve, GJC-only profiles reject, literal ids pass", async () => {
		const agentDir = await mkdtemp(join(tmpdir(), "gajaeway-agy-profiles-"));
		try {
			await Bun.write(
				join(agentDir, "models.yml"),
				[
					"profiles:",
					"  agy-balanced:",
					"    model_mapping: { default: 'google-antigravity/gemini-4-pro:high' }",
					"  gjc-only:",
					"    model_mapping: { default: 'openai-codex/gpt-6-luna:high' }",
				].join("\n"),
			);

			expect(await validateAgyModelSelection({ preset: "agy-balanced" }, agentDir)).toEqual({
				ok: true,
				selection: { preset: "gemini-4-pro:high" },
			});
			expect(resolveAgyModelAndEffort({ preset: "gemini-4-pro:high" })).toEqual({
				model: "gemini-4-pro",
				effort: "high",
			});
			expect(await validateAgyModelSelection({ preset: "gjc-only" }, agentDir)).toMatchObject({
				ok: false,
			});
			expect(await validateAgyModelSelection({ preset: "gemini-4-neon-high" }, agentDir)).toEqual({
				ok: true,
				selection: { preset: "gemini-4-neon-high" },
			});
			expect(await validateAgyModelSelection("openai/gpt-6-luna", agentDir)).toMatchObject({ ok: false });
			expect(await validateAgyModelSelection("z-ai/glm-5.3", agentDir)).toMatchObject({ ok: false });
			expect(await validateAgyModelSelection({ preset: "openai/gpt-6-luna" }, agentDir)).toMatchObject({
				ok: false,
				error: expect.stringContaining("targets another provider"),
			});
			expect(await validateAgyModelSelection({ preset: "z-ai/glm-5.3" }, agentDir)).toMatchObject({ ok: false });
			expect(await validateAgyModelSelection("google-antigravity/gemini-4-pro:high", agentDir)).toEqual({
				ok: true,
				selection: "google-antigravity/gemini-4-pro:high",
			});
			expect(await validateAgyModelSelection("claude-opus-5-5:high", agentDir)).toEqual({
				ok: true,
				selection: "claude-opus-5-5:high",
			});
		} finally {
			await rm(agentDir, { recursive: true, force: true });
		}
	});

	test("config load resolves supported AGY profile presets and rejects GJC-only ones", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-agy-config-model-"));
		try {
			const home = join(root, "home");
			const agentDir = join(root, "agent");
			await mkdir(home, { recursive: true });
			await mkdir(agentDir, { recursive: true });
			await writeFile(
				join(agentDir, "models.yml"),
				[
					"profiles:",
					"  agy-balanced:",
					"    model_mapping: { default: 'google-antigravity/gemini-4-pro:high' }",
					"  gjc-only:",
					"    model_mapping: { default: 'openai-codex/gpt-6-luna:high' }",
				].join("\n"),
			);
			const writeConfig = (model: unknown) =>
				writeFile(
					join(home, "config.json"),
					JSON.stringify({
						schemaVersion: 1,
						engine: "agy",
						gjc: { agentDir },
						model,
					}),
				);

			await writeConfig({ preset: "gjc-only" });
			await expect(loadConfig({ home })).rejects.toThrow("not supported by the agy engine");

			await writeConfig({ preset: "agy-balanced" });
			const config = await loadConfig({ home });
			expect(config.model).toEqual({ preset: "gemini-4-pro:high" });

			await writeConfig("openai/gpt-6-luna");
			await expect(loadConfig({ home })).rejects.toThrow("targets another provider");

			await writeConfig({ preset: "openai/gpt-6-luna" });
			await expect(loadConfig({ home })).rejects.toThrow("targets another provider");

			await writeConfig("gemini-4-neon-high");
			expect((await loadConfig({ home })).model).toBe("gemini-4-neon-high");
		} finally {
			await rm(root, { recursive: true, force: true });
		}
	});
});
