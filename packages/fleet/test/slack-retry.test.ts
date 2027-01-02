import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Places } from "../src/places";
import type { GajaeRuntime } from "../src/runtime";
import { startFleetServer } from "../src/server";
import { Vault } from "../src/vault";

test("a failed Slack connection is retried with the same app and the same approval", async () => {
	const dir = mkdtempSync(join(tmpdir(), "fleet-slack-"));
	const calls: string[] = [];
	const secrets = new Map<string, string>();
	const errors: string[] = [];
	let broken = true;
	const runtime = {
		list: async () => [{ name: "red", state: "running" }],
		exec: async () => ({ exitCode: broken ? 1 : 0, stdout: "", stderr: broken ? "slack: unreachable" : "" }),
	} as unknown as GajaeRuntime;
	const replies: Record<string, object> = {
		"apps.manifest.create": {
			app_id: "A1",
			app_token: "xapp-1",
			credentials: { client_id: "1.2", client_secret: "shh" },
			oauth_authorize_url: "https://slack.com/oauth/v2/authorize?client_id=1.2",
		},
		"oauth.v2.access": { access_token: "xoxb-1", authed_user: { id: "U1" }, team: { name: "Lab" } },
	};
	const vault = new Vault(join(dir, "vault.json"), {
		get: async ({ name }: { name: string }) => secrets.get(name) ?? null,
		set: async ({ name, value }: { name: string; value: string }) => void secrets.set(name, value),
		delete: async ({ name }: { name: string }) => secrets.delete(name),
	} as unknown as ConstructorParameters<typeof Vault>[1]);
	const server = startFleetServer({
		places: new Places(join(dir, "places.json"), runtime),
		vault,
		onError: (_path, message) => errors.push(message),
		fetcher: async (url) => {
			const method = url.split("/").at(-1) ?? "";
			calls.push(method);
			return Response.json({ ok: true, ...replies[method] });
		},
	});
	try {
		const { origin, hash } = new URL(server.url);
		const call = (action: string, body: object) =>
			fetch(`${origin}/api/gajaes/local/red/${action}`, {
				method: "POST",
				headers: { "x-fleet-token": hash.slice(1) },
				body: JSON.stringify(body),
			});
		const { url } = (await (await call("slack", { token: "xoxe.xoxp-a" })).json()) as { url: string };
		const approval = { code: "once", state: new URL(url).searchParams.get("state") };
		expect((await call("slack-approved", approval)).status).toBe(500);
		expect(errors[0]).toContain("slack: unreachable");
		broken = false;
		expect(await (await call("slack-approved", approval)).json()).toEqual({ team: "Lab" });
		expect(calls).toEqual(["apps.manifest.create", "oauth.v2.access"]);
		expect(await vault.list()).toHaveLength(1);
	} finally {
		await server.stop();
		rmSync(dir, { recursive: true, force: true });
	}
});
