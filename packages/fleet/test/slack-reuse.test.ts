import { afterEach, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Places } from "../src/places";
import type { GajaeRuntime } from "../src/runtime";
import { startFleetServer } from "../src/server";
import { Vault } from "../src/vault";

const cleanups: (() => unknown)[] = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

/** A gajae that may already hold Slack tokens, and a Slack that answers as told. */
function start(installed: string, answers: Record<string, object> = {}) {
	const dir = mkdtempSync(join(tmpdir(), "fleet-slack-reuse-"));
	const calls: string[] = [];
	const connected: string[] = [];
	const secrets = new Map<string, string>();
	const runtime = {
		list: async () => [{ name: "red", state: "running" }],
		exec: async (_name: string, command: readonly string[], stdin = "") => {
			if (command.join(" ").includes("slack-bot-token")) return { exitCode: 0, stdout: installed, stderr: "" };
			if (command.join(" ").includes("setup --from-env")) connected.push(stdin);
			return { exitCode: 0, stdout: "", stderr: "" };
		},
	} as unknown as GajaeRuntime;
	let made = 0;
	const server = startFleetServer({
		places: new Places(join(dir, "places.json"), runtime),
		vault: new Vault(join(dir, "vault.json"), {
			get: async ({ name }: { name: string }) => secrets.get(name) ?? null,
			set: async ({ name, value }: { name: string; value: string }) => void secrets.set(name, value),
			delete: async ({ name }: { name: string }) => secrets.delete(name),
		} as unknown as ConstructorParameters<typeof Vault>[1]),
		fetcher: async (url) => {
			const method = url.split("/").at(-1) ?? "";
			calls.push(method);
			await Bun.sleep(5);
			if (answers[method]) return Response.json(answers[method]);
			if (method === "auth.test") return Response.json({ ok: true, team: "Lab" });
			if (method !== "apps.manifest.create") return Response.json({ ok: true });
			made++;
			return Response.json({
				ok: true,
				app_id: `A${made}`,
				app_token: "xapp-new",
				credentials: { client_id: "1.2", client_secret: "shh" },
				oauth_authorize_url: "https://slack.com/oauth/v2/authorize?client_id=1.2",
			});
		},
	});
	cleanups.push(
		() => rmSync(dir, { recursive: true, force: true }),
		() => server.stop(),
	);
	const { origin, hash } = new URL(server.url);
	const call = async (action: string, body: object = {}) => {
		const response = await fetch(`${origin}/api/gajaes/local/red/${action}`, {
			method: "POST",
			headers: { "x-fleet-token": hash.slice(1) },
			body: JSON.stringify(body),
		});
		return { status: response.status, body: (await response.json()) as Record<string, unknown> };
	};
	return { call, calls, connected, made: () => made };
}

test("connecting again uses the app the gajae already has", async () => {
	const { call, connected, made } = start("xoxb-old\nxapp-old\n");
	expect((await call("slack-reuse")).body).toEqual({ step: "connected", team: "Lab" });
	expect(connected).toEqual(["xoxb-old\nxapp-old\n"]);
	expect(made()).toBe(0);
});

test("the window can tell which workspace and app a gajae belongs to, but gets no token", async () => {
	const { call, connected } = start("xoxb-old\nxapp-1-A0OLD-22-secret\n");
	expect((await call("slack-info")).body).toEqual({ team: "Lab", appId: "A0OLD" });
	expect(connected).toEqual([]);
	expect((await start("").call("slack-info")).body).toEqual({});
});

test("an outage is an error and never leads to a new app; a deleted app does", async () => {
	const outage = start("xoxb-old\nxapp-old\n", { "auth.test": { ok: false, error: "service_unavailable" } });
	expect((await outage.call("slack-reuse")).status).toBe(500);
	const deleted = start("xoxb-old\nxapp-old\n", { "auth.test": { ok: false, error: "account_inactive" } });
	expect((await deleted.call("slack-reuse")).body).toEqual({ step: "none" });
	expect([...outage.connected, ...deleted.connected]).toEqual([]);
});

test("an app that was made but not approved is offered again", async () => {
	const { call, made } = start("");
	expect((await call("slack-reuse")).body).toEqual({ step: "none" });
	const first = (await call("slack", { token: "xoxe.xoxp-a" })).body;
	expect((await call("slack-reuse")).body).toEqual({ step: "approve", url: first.url });
	expect(made()).toBe(1);
});

test("two clicks at once make one app", async () => {
	const { call, made } = start("");
	const [first, second] = await Promise.all([
		call("slack", { token: "xoxe.xoxp-a" }),
		call("slack", { token: "xoxe.xoxp-a" }),
	]);
	expect(second.body).toEqual(first.body);
	expect(made()).toBe(1);
});
