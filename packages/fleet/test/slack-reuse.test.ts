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
			if (method === "auth.test") return Response.json({ ok: true, team: "Lab", bot_id: "B0" });
			if (method === "bots.info")
				return Response.json({ ok: true, bot: { app_id: installed.split("\n")[1]?.split("-")[2] } });
			if (method !== "apps.manifest.create") return Response.json({ ok: true });
			made++;
			return Response.json({
				ok: true,
				app_id: `A${made}`,
				app_token: "xapp-1-A1-22-new",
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
	const { call, connected, made } = start("xoxb-old\nxapp-1-A0OLD-22-secret\n");
	expect((await call("slack-reuse")).body).toEqual({ step: "connected", team: "Lab" });
	expect(connected).toEqual(["xoxb-old\nxapp-1-A0OLD-22-secret\n"]);
	expect(made()).toBe(0);
});

test("the window can tell which workspace and app a gajae belongs to, but gets no token", async () => {
	const { call, connected } = start("xoxb-old\nxapp-1-A0OLD-22-secret\n");
	expect((await call("slack-info")).body).toEqual({ team: "Lab", appId: "A0OLD" });
	expect(connected).toEqual([]);
	expect((await start("").call("slack-info")).body).toEqual({});
});

test("an outage is an error and never leads to a new app; a deleted app does", async () => {
	const outage = start("xoxb-old\nxapp-1-A0OLD-22-secret\n", {
		"auth.test": { ok: false, error: "service_unavailable" },
	});
	expect((await outage.call("slack-reuse")).status).toBe(500);
	const deleted = start("xoxb-old\nxapp-1-A0OLD-22-secret\n", {
		"auth.test": { ok: false, error: "account_inactive" },
	});
	expect((await deleted.call("slack-reuse")).body).toEqual({ step: "none" });
	expect([...outage.connected, ...deleted.connected]).toEqual([]);
});

test("a torn bot and app token pair is not accepted as healthy", async () => {
	const torn = start("xoxb-new\nxapp-1-A0OLD-22-secret\n", {
		"bots.info": { ok: true, bot: { app_id: "A1OTHER" } },
	});
	expect((await torn.call("slack-reuse")).body).toEqual({ step: "none" });
	expect(torn.connected).toEqual([]);
	expect(torn.made()).toBe(0);
});

test("an app that may not look up its own bot is still connected again", async () => {
	const tokens = "xoxb-old\nxapp-1-A0OLD-22-secret\n";
	const { call, connected, made } = start(tokens, { "bots.info": { ok: false, error: "missing_scope" } });
	expect((await call("slack-reuse")).body).toEqual({ step: "connected", team: "Lab" });
	expect(connected).toEqual([tokens]);
	expect(made()).toBe(0);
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

test("different workspace tokens at once are not coalesced", async () => {
	const { call, made } = start("");
	const tokens = ["xoxe.xoxp-a", "xoxe.xoxp-b"];
	const results = await Promise.all(tokens.map((token) => call("slack", { token })));
	expect(results.map((result) => result.status).sort((a, b) => a - b)).toEqual([200, 400]);
	expect(made()).toBe(1);
	const rejectedIndex = results.findIndex((result) => result.status === 400);
	const rejectedToken = tokens[rejectedIndex];
	if (!rejectedToken) throw new Error("expected one rejected workspace token");
	expect(results[rejectedIndex]?.body.error).toContain("another Slack workspace");
	// The refused request can be retried after the first operation finishes.
	expect((await call("slack", { token: rejectedToken })).status).toBe(200);
	expect(made()).toBe(2);
});

function restartable() {
	const dir = mkdtempSync(join(tmpdir(), "fleet-slack-restart-"));
	cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
	const secrets = new Map<string, string>();
	const connected: { stdin: string; command: readonly string[] }[] = [];
	const appByBot = new Map<string, string>([["xoxb-old", "A0OLD"]]);
	const revoked = new Set<string>();
	let installed = "";
	let connectFails = false;
	let failSecretSet = false;
	let made = 0;
	const machines = new Map<string, Gajae>([["red", { name: "red", state: "running", identity: "id-red" }]]);
	let fetchHook: ((method: string) => Promise<void> | undefined) | undefined;
	let execHook: ((line: string) => Promise<void> | undefined) | undefined;
	const runtime = {
		list: async () => [...machines.values()],
		create: async (name: string) => {
			machines.set(name, { name, state: "running", identity: `id-${name}` });
			return `id-${name}`;
		},
		exec: async (_name: string, command: readonly string[], stdin = "") => {
			const line = command.join(" ");
			if (execHook) await execHook(line);
			if (line.includes("slack-bot-token")) return { exitCode: 0, stdout: installed, stderr: "" };
			if (line.includes("setup --from-env")) {
				if (connectFails) return { exitCode: 1, stdout: "", stderr: "connect interrupted" };
				connected.push({ stdin, command });
				installed = stdin;
			}
			return { exitCode: 0, stdout: "", stderr: "" };
		},
		delete: async (name: string) => {
			machines.delete(name);
			if (name === "red") installed = "";
		},
	} as unknown as GajaeRuntime;
	const vault = new Vault(join(dir, "vault.json"), {
		get: async ({ name }: { name: string }) => secrets.get(name) ?? null,
		set: async ({ name, value }: { name: string; value: string }) => {
			if (failSecretSet) {
				failSecretSet = false;
				throw new Error("keychain busy");
			}
			secrets.set(name, value);
		},
		delete: async ({ name }: { name: string }) => secrets.delete(name),
	} as unknown as ConstructorParameters<typeof Vault>[1]);
	const updateMany = vault.updateMany.bind(vault);
	let failUpdate = false;
	vault.updateMany = async (patches) => {
		if (failUpdate) {
			failUpdate = false;
			throw new Error("vault update failed");
		}
		return await updateMany(patches);
	};
	const open = () => {
		const server = startFleetServer({
			places: new Places(join(dir, "places.json"), runtime),
			vault,
			fetcher: async (url, init) => {
				const method = url.split("/").at(-1) ?? "";
				if (fetchHook) await fetchHook(method);
				const headers = (init?.headers ?? {}) as Record<string, string>;
				const token = (headers.authorization ?? "").replace(/^Bearer\s+/i, "");
				const appId = appByBot.get(token);
				if (method === "auth.test") {
					if (appId && revoked.has(appId)) return Response.json({ ok: false, error: "account_inactive" });
					return Response.json({ ok: true, team: "Lab", bot_id: `B-${token}` });
				}
				if (method === "bots.info") return Response.json({ ok: true, bot: { app_id: appId } });
				if (method === "oauth.v2.access") {
					const number = made;
					const access = `xoxb-${number}`;
					appByBot.set(access, `A${number}`);
					return Response.json({
						ok: true,
						access_token: access,
						authed_user: { id: `U${number}` },
						team: { name: "Lab" },
					});
				}
				if (method !== "apps.manifest.create") return Response.json({ ok: true });
				made++;
				return Response.json({
					ok: true,
					app_id: `A${made}`,
					app_token: `xapp-1-A${made}-22-new`,
					credentials: { client_id: "1.2", client_secret: "shh" },
					oauth_authorize_url: "https://slack.com/oauth/v2/authorize?client_id=1.2",
				});
			},
		});
		let stopped = false;
		const stop = async () => {
			if (stopped) return;
			stopped = true;
			await server.stop();
		};
		cleanups.push(stop);
		const { origin, hash } = new URL(server.url);
		const call = async (action: string, body: object = {}) => {
			const path = action.startsWith("/") ? action.slice(1) : `gajaes/local/red/${action}`;
			const response = await fetch(`${origin}/api/${path}`, {
				method: "POST",
				headers: { "x-fleet-token": hash.slice(1) },
				body: JSON.stringify(body),
			});
			return { status: response.status, body: (await response.json()) as Record<string, unknown> };
		};
		return { call, stop };
	};
	return {
		open,
		vault,
		connected,
		made: () => made,
		setInstalled: (value: string) => {
			installed = value;
		},
		setConnectFails: (value: boolean) => {
			connectFails = value;
		},
		failNextSecretSet: () => {
			failSecretSet = true;
		},
		failNextVaultUpdate: () => {
			failUpdate = true;
		},
		setFetcherHook: (hook: ((method: string) => Promise<void> | undefined) | undefined) => {
			fetchHook = hook;
		},
		setExecHook: (hook: ((line: string) => Promise<void> | undefined) | undefined) => {
			execHook = hook;
		},
		revoke: (appId: string) => void revoked.add(appId),
	};
}

async function approveSlack(
	call: (action: string, body?: object) => Promise<{ status: number; body: Record<string, unknown> }>,
	token = "xoxe.xoxp-a",
	code = "once",
) {
	const started = await call("slack", { token });
	expect(started.status).toBe(200);
	const state = new URL(started.body.url as string).searchParams.get("state");
	return await call("slack-approved", { code, state });
}

test("a restart recovers the saved approval before asking for a new Slack app", async () => {
	const shared = restartable();
	shared.setConnectFails(true);
	const first = shared.open();
	expect((await approveSlack(first.call)).status).toBe(500);
	expect(shared.made()).toBe(1);
	await first.stop();

	shared.setConnectFails(false);
	const second = shared.open();
	expect((await second.call("slack-reuse")).body).toEqual({ step: "connected", team: "Lab" });
	expect(shared.connected).toHaveLength(1);
	expect(shared.connected[0]?.stdin).toBe("xoxb-1\nxapp-1-A1-22-new\n");
	expect(shared.connected[0]?.command.slice(-2)).toEqual(["--owner", "U1"]);
	expect(shared.made()).toBe(1);
	await second.stop();
});

test("an interrupted workspace move recovers the newly approved app, not the old installed tokens", async () => {
	const shared = restartable();
	shared.setInstalled("xoxb-old\nxapp-1-A0OLD-22-secret\n");
	shared.setConnectFails(true);
	const first = shared.open();
	expect((await approveSlack(first.call)).status).toBe(500);
	await first.stop();

	shared.setConnectFails(false);
	const second = shared.open();
	expect((await second.call("slack-reuse")).body).toEqual({ step: "connected", team: "Lab" });
	expect(shared.connected).toHaveLength(1);
	expect(shared.connected[0]?.stdin).toBe("xoxb-1\nxapp-1-A1-22-new\n");
	await second.stop();
});

test("a revoked newest workspace does not fall back to an older one", async () => {
	const shared = restartable();
	const first = shared.open();
	expect((await approveSlack(first.call, "xoxe.xoxp-a", "one")).status).toBe(200);
	expect((await approveSlack(first.call, "xoxe.xoxp-b", "two")).status).toBe(200);
	expect(shared.made()).toBe(2);
	await first.stop();

	shared.revoke("A2");
	shared.setInstalled("");
	const second = shared.open();
	expect((await second.call("slack-reuse")).body).toEqual({ step: "none" });
	expect(shared.connected).toHaveLength(2);
	expect(shared.connected.at(-1)?.stdin).toBe("xoxb-2\nxapp-1-A2-22-new\n");
	await second.stop();
});

test("deleting a gajae detaches its saved Slack credential from a later same-named one", async () => {
	const shared = restartable();
	const first = shared.open();
	expect((await approveSlack(first.call)).status).toBe(200);
	expect((await first.call("delete")).status).toBe(200);
	await first.stop();

	const second = shared.open();
	expect((await second.call("slack-reuse")).body).toEqual({ step: "none" });
	expect(shared.connected).toHaveLength(1);
	await second.stop();
});

test("deleting and recreating a same-named gajae in one process discards its approvals and saved credential", async () => {
	const shared = restartable();
	shared.setConnectFails(true);
	const server = shared.open();
	expect((await approveSlack(server.call)).status).toBe(500);
	expect((await server.call("delete")).status).toBe(200);
	shared.setConnectFails(false);
	expect((await server.call("slack-reuse")).body).toEqual({ step: "none" });
	expect(shared.connected).toEqual([]);
	await server.stop();
});

test("deleting an unapproved Slack app in the same process removes its approval", async () => {
	const shared = restartable();
	const server = shared.open();
	expect((await server.call("slack", { token: "xoxe.xoxp-a" })).status).toBe(200);
	expect((await server.call("delete")).status).toBe(200);
	expect((await server.call("slack-reuse")).body).toEqual({ step: "none" });
	await server.stop();
});

test("a failed delete-time vault cleanup leaves the gajae deletable and retries cleanly", async () => {
	const shared = restartable();
	const server = shared.open();
	expect((await approveSlack(server.call)).status).toBe(200);
	shared.failNextVaultUpdate();
	expect((await server.call("delete")).status).toBe(500);
	expect((await server.call("delete")).status).toBe(200);
	expect((await server.call("slack-reuse")).body).toEqual({ step: "none" });
	await server.stop();
});

test("a newer active credential beats an older pending one left by a partial crash", async () => {
	const shared = restartable();
	shared.setConnectFails(true);
	const first = shared.open();
	expect((await approveSlack(first.call)).status).toBe(500);
	shared.setConnectFails(false);
	expect((await approveSlack(first.call)).status).toBe(200);
	const oldEntry = (await shared.vault.list()).find((entry) => entry.label.endsWith(" · A1"));
	if (!oldEntry) throw new Error("expected the older Slack credential");
	await shared.vault.update(oldEntry.id, { gajae: "local/red", pending: true });
	await first.stop();

	const second = shared.open();
	expect((await second.call("slack-reuse")).body).toEqual({ step: "connected", team: "Lab" });
	expect(shared.connected).toHaveLength(2);
	expect(shared.connected.at(-1)?.stdin).toBe("xoxb-2\nxapp-1-A2-22-new\n");
	await second.stop();
});

test("a newly created Slack app supersedes an older waiting approval", async () => {
	const shared = restartable();
	const server = shared.open();
	const older = await server.call("slack", { token: "xoxe.xoxp-a" });
	const newer = await server.call("slack", { token: "xoxe.xoxp-b" });
	expect(older.status).toBe(200);
	expect(newer.status).toBe(200);
	const olderState = new URL(older.body.url as string).searchParams.get("state");
	const newerState = new URL(newer.body.url as string).searchParams.get("state");
	expect((await server.call("slack-approved", { code: "old", state: olderState })).status).toBe(400);
	expect((await server.call("slack-approved", { code: "new", state: newerState })).status).toBe(200);
	expect(shared.connected).toHaveLength(1);
	expect(shared.connected[0]?.stdin).toBe("xoxb-2\nxapp-1-A2-22-new\n");
	await server.stop();
});

test("a delete during slack-reuse invalidates the connection before it connects", async () => {
	const shared = restartable();
	shared.setInstalled("xoxb-old\nxapp-1-A0OLD-22-secret\n");
	let release!: () => void;
	let paused!: () => void;
	const wait = new Promise<void>((resolve) => {
		paused = resolve;
	});
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	shared.setFetcherHook(async (method) => {
		if (method !== "auth.test") return;
		paused();
		await gate;
	});
	const server = shared.open();
	const reuse = server.call("slack-reuse");
	await wait;
	expect((await server.call("delete")).status).toBe(200);
	release();
	expect((await reuse).status).toBe(400);
	expect(shared.connected).toEqual([]);
	shared.setFetcherHook(undefined);
	await server.stop();
});

test("a delete while resolving a saved credential invalidates slack-reuse before connecting", async () => {
	const shared = restartable();
	let release!: () => void;
	let paused!: () => void;
	const wait = new Promise<void>((resolve) => {
		paused = resolve;
	});
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	shared.setFetcherHook(async (method) => {
		if (method !== "auth.test") return;
		paused();
		await gate;
	});
	const server = shared.open();
	expect((await approveSlack(server.call)).status).toBe(200);
	shared.setInstalled("");
	shared.setFetcherHook(async (method) => {
		if (method !== "auth.test") return;
		paused();
		await gate;
	});
	const reuse = server.call("slack-reuse");
	await wait;
	expect((await server.call("delete")).status).toBe(200);
	release();
	expect((await reuse).status).toBe(400);
	expect(shared.connected).toHaveLength(1);
	shared.setFetcherHook(undefined);
	await server.stop();
});

test("reissue retries a failed Slack cleanup before recovering any saved credential", async () => {
	const shared = restartable();
	const server = shared.open();
	expect((await approveSlack(server.call)).status).toBe(200);
	expect((await server.call("delete")).status).toBe(200);
	const oldEntry = (await shared.vault.list()).find((entry) => entry.label.endsWith(" · A1"));
	if (!oldEntry) throw new Error("expected the old Slack credential");
	await shared.vault.update(oldEntry.id, { gajae: "local/red", pending: false });
	shared.failNextVaultUpdate();
	const issued = await server.call("/gajaes/local", { name: "red", engine: "codex" });
	expect(issued).toEqual({ status: 200, body: {} });
	await Bun.sleep(30);
	expect((await server.call("slack-reuse")).body).toEqual({ step: "none" });
	expect(shared.connected).toHaveLength(1);
	await server.stop();
});

test("a stale cleanup marker does not detach a newly settled credential", async () => {
	const shared = restartable();
	const server = shared.open();
	expect((await approveSlack(server.call)).status).toBe(200);
	expect((await server.call("delete")).status).toBe(200);
	const oldEntry = (await shared.vault.list()).find((entry) => entry.label.endsWith(" · A1"));
	if (!oldEntry) throw new Error("expected the old Slack credential");
	await shared.vault.update(oldEntry.id, { gajae: "local/red", pending: false });
	shared.failNextVaultUpdate();
	expect((await server.call("/gajaes/local", { name: "red", engine: "codex" })).status).toBe(200);
	await Bun.sleep(30);
	expect((await approveSlack(server.call, "xoxe.xoxp-b")).status).toBe(200);
	shared.setInstalled("");
	// Same server, so the in-memory cleanup marker only clears if settle succeeded.
	expect((await server.call("slack-reuse")).body).toEqual({ step: "connected", team: "Lab" });
	expect(shared.connected.at(-1)?.stdin).toBe("xoxb-2\nxapp-1-A2-22-new\n");
	await server.stop();
});

test("a failed stale credential detach is retried or refused before saved credential reuse", async () => {
	const shared = restartable();
	const server = shared.open();
	const started = await server.call("slack", { token: "xoxe.xoxp-a" });
	const state = new URL(started.body.url as string).searchParams.get("state");
	let release!: () => void;
	let paused!: () => void;
	const wait = new Promise<void>((resolve) => {
		paused = resolve;
	});
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	let pauseConnect = true;
	shared.setExecHook(async (line) => {
		if (!pauseConnect || !line.includes("setup --from-env")) return;
		pauseConnect = false;
		paused();
		await gate;
	});
	const approving = server.call("slack-approved", { code: "once", state });
	await wait;
	const newer = await server.call("slack", { token: "xoxe.xoxp-b" });
	shared.failNextVaultUpdate();
	release();
	expect((await approving).status).toBe(500);
	expect(newer.status).toBe(200);
	shared.setInstalled("");
	shared.setExecHook(undefined);

	// The stale credential's detach failed; saved reuse refuses until the retry succeeds.
	shared.failNextVaultUpdate();
	expect((await server.call("slack-reuse")).status).toBe(500);
	const recovered = await server.call("slack-reuse");
	expect(recovered.body).toEqual({ step: "approve", url: newer.body.url });
	expect(shared.connected).toHaveLength(1);
	await server.stop();
});

test("a transient vault write failure is retried by slack-approved before connecting", async () => {
	const shared = restartable();
	const server = shared.open();
	const started = await server.call("slack", { token: "xoxe.xoxp-a" });
	expect(started.status).toBe(200);
	const state = new URL(started.body.url as string).searchParams.get("state");
	shared.failNextSecretSet();
	expect((await server.call("slack-approved", { code: "once", state })).status).toBe(500);
	expect(shared.connected).toEqual([]);
	expect((await server.call("slack-approved", { code: "once", state })).status).toBe(200);
	expect(shared.connected).toHaveLength(1);
	await server.stop();
});
