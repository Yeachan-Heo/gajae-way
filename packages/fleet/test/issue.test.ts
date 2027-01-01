import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { assertCustomApi } from "../src/brain";
import { Fleet } from "../src/fleet";
import { contextKubectl, KubeRuntime } from "../src/kube";
import type { CommandRunner } from "../src/runtime";

/** A cluster that answers kubectl; `fail` names the subcommand that is refused. */
function cluster(fail: string, alsoFail = "") {
	const calls: string[] = [];
	const run: CommandRunner = async (command) => {
		const verb = command[3] ?? "";
		calls.push(verb);
		const refused = verb === fail || verb === alsoFail;
		return { exitCode: refused ? 1 : 0, stdout: '{"items":[]}', stderr: refused ? `${verb} refused` : "" };
	};
	const runtime = new KubeRuntime({ image: "x", namespace: "gajaes", kubectl: contextKubectl("prod") }, run);
	return { calls, fleet: new Fleet(runtime) };
}

test("losing a race for a name never deletes the gajae that won it", async () => {
	const { calls, fleet } = cluster("create");
	await expect(fleet.issue("red", "codex")).rejects.toThrow("create refused");
	expect(calls).toEqual(["get", "create"]);
});

test("a machine this issue made is removed when a later step fails", async () => {
	for (const step of ["rollout", "exec"]) {
		const { calls, fleet } = cluster(step);
		await expect(fleet.issue("red", "codex")).rejects.toThrow(`${step} refused`);
		expect(calls.filter((verb) => verb === "delete")).toHaveLength(1);
	}
});

test("a failed removal is reported with the original failure", async () => {
	const error = await cluster("exec", "delete")
		.fleet.issue("red", "codex")
		.catch((reason: Error) => reason.message);
	expect(error).toContain("exec refused");
	expect(error).toContain("still exists");
});

test("plain HTTP is accepted only for an API on this computer", () => {
	const api = { format: "openai-completions", apiKey: "k" } as const;
	for (const host of ["localhost:1234", "127.0.0.1", "[::1]:80", "host.lima.internal:4555"])
		assertCustomApi({ ...api, baseUrl: `http://${host}/v1` });
	for (const host of ["llm.example.com", "192.168.0.5:8000", "localhost.evil.test"])
		expect(() => assertCustomApi({ ...api, baseUrl: `http://${host}/v1` })).toThrow("https://");
});

test.if(process.platform === "darwin" && process.arch === "arm64")(
	"an install that fails during the swap keeps the previous app",
	async () => {
		const dir = mkdtempSync(join(tmpdir(), "install-app-"));
		const bin = join(dir, "bin");
		const apps = join(dir, "apps");
		mkdirSync(join(apps, "Gajae.app"), { recursive: true });
		mkdirSync(bin);
		writeFileSync(join(apps, "Gajae.app", "version"), "old");
		const stubs: Record<string, string> = {
			curl: "exit 0",
			codesign: "exit 0",
			pgrep: "exit 1",
			open: "exit 0",
			ditto: 'mkdir -p "$4/Gajae.app"',
			// Refuses only the move that puts the new app in place.
			mv: 'case "$1" in */.gajae-install-*/Gajae.app) exit 1 ;; esac; exec /bin/mv "$@"',
		};
		for (const [name, body] of Object.entries(stubs))
			writeFileSync(join(bin, name), `#!/bin/sh\n${body}\n`, { mode: 0o755 });
		const child = Bun.spawn(["sh", join(import.meta.dir, "../../../scripts/install-app.sh")], {
			env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, GAJAE_APP_DIR: apps },
			stdout: "ignore",
			stderr: "ignore",
		});
		expect(await child.exited).not.toBe(0);
		expect(readFileSync(join(apps, "Gajae.app", "version"), "utf8")).toBe("old");
		expect(readdirSync(apps)).toEqual(["Gajae.app"]);
		rmSync(dir, { recursive: true, force: true });
	},
	30_000,
);
