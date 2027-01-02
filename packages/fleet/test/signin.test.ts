import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Places } from "../src/places";
import type { GajaeRuntime } from "../src/runtime";
import { startFleetServer } from "../src/server";
import { Vault } from "../src/vault";

const PROMPT = "printf 'https://auth.openai.com/codex/device\\nEnter code: WNI0-DCHVR\\n'; sleep 0.2;";

test("inspect tells how a sign-in ended and which accounts are connected", async () => {
	const dir = mkdtempSync(join(tmpdir(), "fleet-signin-"));
	let exit = 1;
	const runtime = {
		list: async () => [{ name: "red", state: "running" }],
		verify: async () => {},
		exec: async (_name: string, command: readonly string[]) => ({
			exitCode: 0,
			stdout: command.join(" ").includes("accounts list")
				? "openai-codex\nopenai-codex\n"
				: '{"engine":"gjc"}\n\nready\n',
			stderr: "",
		}),
		hostCommand: () => ["sh", "-c", `${PROMPT} exit ${exit}`],
	} as unknown as GajaeRuntime;
	const server = startFleetServer({
		places: new Places(join(dir, "places.json"), runtime),
		vault: new Vault(join(dir, "vault.json")),
	});
	try {
		const { origin, hash } = new URL(server.url);
		const call = async (action: string, body: object = {}) =>
			(await (
				await fetch(`${origin}/api/gajaes/local/red/${action}`, {
					method: "POST",
					headers: { "x-fleet-token": hash.slice(1) },
					body: JSON.stringify(body),
				})
			).json()) as Record<string, unknown>;
		const outcome = async () => {
			for (let i = 0; i < 200; i++) {
				const { signIn } = await call("inspect");
				if (signIn) return signIn;
				await Bun.sleep(20);
			}
		};
		expect((await call("inspect")).logins).toEqual(["openai-codex"]);
		await call("login", { method: "gjc-codex" });
		expect(await outcome()).toBe("failed");
		exit = 0;
		await call("login", { method: "gjc-codex" });
		expect((await call("inspect")).signIn).toBeUndefined();
		expect(await outcome()).toBe("done");
	} finally {
		await server.stop();
		rmSync(dir, { recursive: true, force: true });
	}
}, 30_000);
