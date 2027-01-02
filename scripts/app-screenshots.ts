#!/usr/bin/env bun
/**
 * Takes the README's pictures of the macOS app: `bun scripts/app-screenshots.ts`.
 * It serves the real window with a made-up gajae, so it needs no VM, account or key,
 * and nothing personal can end up in a picture. macOS with Xcode's command line tools.
 */
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AsideBridge } from "../packages/fleet/src/bridge";
import { Places } from "../packages/fleet/src/places";
import type { GajaeRuntime } from "../packages/fleet/src/runtime";
import { startFleetServer } from "../packages/fleet/src/server";
import { Vault } from "../packages/fleet/src/vault";

const root = join(import.meta.dir, "..");
const out = join(root, "docs", "images");

interface Scene {
	readonly file: string;
	readonly height: number;
	readonly gajae: boolean;
	readonly logins: string;
	readonly model?: string;
	readonly platforms: string;
	readonly press: readonly string[];
}

const SCENES: readonly Scene[] = [
	{ file: "app-1-start.png", height: 620, gajae: false, logins: "", platforms: "", press: [] },
	{ file: "app-2-ai.png", height: 840, gajae: true, logins: "", platforms: "", press: ["ChatGPT"] },
	{
		file: "app-3-slack.png",
		height: 980,
		gajae: true,
		logins: "openai-codex\n",
		model: "openai-codex/gpt-5.5",
		platforms: "",
		press: ["Slack"],
	},
	{
		file: "app-4-ready.png",
		height: 640,
		gajae: true,
		logins: "openai-codex\n",
		model: "openai-codex/gpt-5.5",
		platforms: "slack,discord",
		press: [],
	},
];

function runtimeOf(scene: Scene): GajaeRuntime {
	const reply = (stdout: string) => ({ exitCode: 0, stdout, stderr: "" });
	return {
		list: async () => (scene.gajae ? [{ name: "gajae", state: "running" }] : []),
		verify: async () => {},
		exec: async (_name: string, command: readonly string[]) => {
			const script = command.join(" ");
			if (script.includes("slack-bot-token"))
				return reply(scene.platforms.includes("slack") ? "xoxb-example\nxapp-1-AEXAMPLE-1-example\n" : "");
			if (script.includes("accounts list")) return reply(scene.logins);
			return reply(`${JSON.stringify({ engine: "gjc", model: scene.model })}\n${scene.platforms}\nready\n`);
		},
		hostCommand: () => [
			"sh",
			"-c",
			"printf 'https://auth.openai.com/codex/device\\nEnter code: GAJA-E2345\\n'; sleep 30",
		],
	} as unknown as GajaeRuntime;
}

const work = await mkdtemp(join(tmpdir(), "gajae-shots-"));
try {
	await mkdir(out, { recursive: true });
	const tool = join(work, "capture");
	await Bun.$`swiftc -O -swift-version 5 ${join(root, "scripts", "app-screenshots.swift")} -o ${tool}`;
	for (const scene of SCENES) {
		const secrets = new Map<string, string>();
		const server = startFleetServer({
			places: new Places(join(work, `${scene.file}.json`), runtimeOf(scene)),
			vault: new Vault(join(work, `${scene.file}-vault.json`), {
				get: async ({ name }) => secrets.get(name) ?? null,
				set: async ({ name, value }) => void secrets.set(name, value),
				delete: async ({ name }) => secrets.delete(name),
			}),
			bridge: { enabled: async () => true, connected: () => true } as unknown as AsideBridge,
			fetcher: async (url) =>
				Response.json(
					url.endsWith("bots.info")
						? { ok: true, bot: { app_id: "AEXAMPLE" } }
						: { ok: true, team: "Lobster Inc", bot_id: "BEXAMPLE" },
				),
		});
		try {
			const steps = scene.press.map(
				(label) =>
					`[...document.querySelectorAll("button")].find((button) => button.textContent.startsWith(${JSON.stringify(label)})).click()`,
			);
			await Bun.$`${tool} ${server.url} ${join(out, scene.file)} ${scene.height} ${steps}`;
			console.log(join("docs", "images", scene.file));
		} finally {
			await server.stop();
		}
	}
} finally {
	await rm(work, { recursive: true, force: true });
}
process.exit(0);
