import { afterEach, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Places } from "../src/places";
import type { Gajae, GajaeRuntime } from "../src/runtime";
import { startFleetServer } from "../src/server";
import { Vault } from "../src/vault";

const cleanups: (() => unknown)[] = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0)) await cleanup();
});

function start(overrides: Partial<GajaeRuntime> = {}) {
	const dir = mkdtempSync(join(tmpdir(), "fleet-server-"));
	const machines = new Map<string, Gajae>();
	const execs: { command: readonly string[]; stdin?: string }[] = [];
	const runtime: GajaeRuntime = {
		list: async () => [...machines.values()],
		create: async (name) => void machines.set(name, { name, state: "running" }),
		start: async () => {},
		stop: async (name) => void machines.set(name, { name, state: "stopped" }),
		delete: async (name) => void machines.delete(name),
		exec: async (_name, command, stdin) => {
			execs.push({ command, ...(stdin === undefined ? {} : { stdin }) });
			return { exitCode: 0, stdout: "", stderr: "" };
		},
		hostCommand: () => ["false"],
		...overrides,
	};
	const secrets = new Map<string, string>();
	const vault = new Vault(join(dir, "vault.json"), {
		get: async ({ name }) => secrets.get(name) ?? null,
		set: async ({ name, value }) => void secrets.set(name, value),
		delete: async ({ name }) => secrets.delete(name),
	});
	const server = startFleetServer({
		places: new Places(join(dir, "places.json"), runtime),
		vault,
		readLocal: async () => undefined,
	});
	cleanups.push(server.stop, () => rmSync(dir, { recursive: true, force: true }));
	const { origin, hash } = new URL(server.url);
	const call = async (path: string, body?: object, headers: Record<string, string> = {}) => {
		const response = await fetch(`${origin}/api/${path}`, {
			method: body ? "POST" : "GET",
			headers: { "x-fleet-token": hash.slice(1), ...headers },
			...(body ? { body: JSON.stringify(body) } : {}),
		});
		return { status: response.status, body: (await response.json().catch(() => null)) as Record<string, unknown> };
	};
	return { origin, call, execs, machines };
}

test("the API refuses a missing token and a foreign host", async () => {
	const { origin, call } = start();
	expect((await call("state", undefined, { "x-fleet-token": "" })).status).toBe(401);
	expect((await call("state", undefined, { host: "evil.test" })).status).toBe(403);
	expect((await call("state")).status).toBe(200);
	const page = await fetch(origin);
	expect(page.headers.get("content-type")).toContain("text/html");
	expect(await page.text()).toContain("새 가재");
});

test("a gajae is issued, listed and deleted", async () => {
	const { call, machines } = start();
	expect((await call("gajaes/local", { name: "red", engine: "codex" })).status).toBe(200);
	await Bun.sleep(10);
	expect((await call("gajaes/local")).body.gajaes).toEqual([{ name: "red", state: "running", color: "coral" }]);
	expect((await call("gajaes/local/red/delete", {})).status).toBe(200);
	expect(machines.size).toBe(0);
});

test("a failed issue stays visible with its reason until it is dismissed", async () => {
	const { call } = start({
		create: async () => {
			throw new Error("no disk space");
		},
	});
	await call("gajaes/local", { name: "red", engine: "codex" });
	await Bun.sleep(10);
	expect((await call("gajaes/local")).body.gajaes).toEqual([
		{ name: "red", state: "failed", error: "no disk space", color: "coral" },
	]);
	await call("gajaes/local/red/delete", {});
	expect((await call("gajaes/local")).body.gajaes).toEqual([]);
});

test("dismissing a failed issue whose cleanup failed retries deletion before clearing it", async () => {
	let deleteAttempts = 0;
	let failDelete = true;
	const { call, machines } = start({
		exec: async () => ({ exitCode: 1, stdout: "", stderr: "bootstrap boom" }),
		delete: async (name) => {
			deleteAttempts += 1;
			if (failDelete) throw new Error("delete refused");
			machines.delete(name);
		},
	});
	await call("gajaes/local", { name: "red", engine: "codex" });
	await Bun.sleep(10);
	expect(deleteAttempts).toBe(1);
	expect(machines.has("red")).toBe(true);
	const listed = (await call("gajaes/local")).body.gajaes as { name: string; state: string; error?: string }[];
	expect(listed).toHaveLength(1);
	expect(listed[0]?.state).toBe("failed");
	expect(listed[0]?.error).toContain("still exists");

	// Re-issuing before the leftover machine is removed is refused.
	expect((await call("gajaes/local", { name: "red", engine: "codex" })).status).toBe(400);

	// Dismissing retries deletion; if deletion still fails, the failed record stays visible.
	expect((await call("gajaes/local/red/delete", {})).status).toBe(500);
	expect(deleteAttempts).toBe(2);
	expect(machines.has("red")).toBe(true);
	expect(((await call("gajaes/local")).body.gajaes as unknown[]).length).toBe(1);

	// Once deletion succeeds, the machine and the failed record are both gone.
	failDelete = false;
	expect((await call("gajaes/local/red/delete", {})).status).toBe(200);
	expect(deleteAttempts).toBe(3);
	expect(machines.has("red")).toBe(false);
	expect((await call("gajaes/local")).body.gajaes).toEqual([]);
});

test("vault secrets go to the gajae on stdin and never back to the UI", async () => {
	const { call, execs } = start();
	const added = await call("vault", { kind: "slack", label: "work", botToken: "xoxb-1", appToken: "xapp-2" });
	expect(JSON.stringify((await call("state")).body)).not.toContain("xoxb-1");
	expect((await call("gajaes/local/red/connect", { credential: added.body.id, owner: "U1" })).status).toBe(200);
	expect(execs[0]?.stdin).toBe("xoxb-1\nxapp-2\n");
	expect(execs[0]?.command.join(" ")).not.toContain("xoxb-1");
	expect(execs[0]?.command.slice(-3)).toEqual(["slack", "--owner", "U1"]);
});

test("bad input is a 400, not a command", async () => {
	const { call, execs } = start();
	expect((await call("gajaes/local", { name: "../x", engine: "codex" })).status).toBe(400);
	expect((await call("gajaes/local", { name: "red", engine: "gpt" })).status).toBe(400);
	expect((await call("gajaes/local/red/copy-login", { engine: "codex" })).body.error).toContain("not signed in");
	expect((await call("discord-invite", { appId: "1&scope=x" })).status).toBe(400);
	expect(execs).toEqual([]);
});
