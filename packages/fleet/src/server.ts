import { randomBytes, timingSafeEqual } from "node:crypto";
import { generateDiscordInviteUrl } from "../../cli/src/discord-setup";
import { generateSlackManifestUrl } from "../../cli/src/slack-setup";
import { API_FORMATS, assertCustomApi, type CustomApi, connectApi, listModels, setModel } from "./brain";
import { openChat } from "./chat";
import { COPY_ENGINES, type CopyEngine, installLogin, readLocalLogin } from "./credentials";
import type { ChatCredential, Fleet } from "./fleet";
import { ENGINES, LOGIN_METHODS, type LoginSession, startLogin } from "./login";
import type { Places } from "./places";
import { assertGajaeName, IdentityMismatchError, LeftoverGajaeError } from "./runtime";
import page from "./ui.html" with { type: "text" };
import { CREDENTIAL_KINDS, type CredentialKind, type Vault } from "./vault";

export interface FleetServerOptions {
	readonly places: Places;
	readonly vault: Vault;
	/** 0 picks a free port. */
	readonly port?: number;
	readonly readLocal?: (engine: CopyEngine) => Promise<string | undefined>;
}

class BadRequest extends Error {}

type Body = Readonly<Record<string, unknown>>;

function text(body: Body, key: string): string {
	const value = body[key];
	if (typeof value !== "string" || !value.trim()) throw new BadRequest(`${key} is required`);
	return value.trim();
}

function gajaeName(value: string): string {
	try {
		assertGajaeName(value);
	} catch (error) {
		throw new BadRequest((error as Error).message);
	}
	return value;
}

function oneOf<T extends string>(allowed: readonly T[], body: Body, key: string): T {
	const value = text(body, key);
	if (!(allowed as readonly string[]).includes(value)) throw new BadRequest(`unknown ${key}: ${value}`);
	return value as T;
}

/** Slack and a custom API have several fields, so their vault secret is JSON; the others are stored verbatim. */
function secretOf(kind: CredentialKind, body: Body): string {
	if (kind === "api") {
		const model = typeof body.model === "string" && body.model.trim() ? { model: body.model.trim() } : {};
		const api: CustomApi = {
			baseUrl: text(body, "baseUrl"),
			format: oneOf(API_FORMATS, body, "format"),
			apiKey: text(body, "apiKey"),
			...model,
		};
		assertCustomApi(api);
		return JSON.stringify(api);
	}
	if (kind !== "slack") return text(body, "token");
	return JSON.stringify({ botToken: text(body, "botToken"), appToken: text(body, "appToken") });
}

function chatCredential(kind: CredentialKind, secret: string): ChatCredential {
	if (kind === "slack") return { platform: "slack", ...(JSON.parse(secret) as { botToken: string; appToken: string }) };
	if (kind === "api") throw new BadRequest("this credential is not for a chat platform");
	return { platform: kind, token: secret };
}

/**
 * The control plane: issue, sign in, connect, stop and delete gajaes. It binds
 * loopback only and every API call needs the token from the launch URL, so
 * neither other local users nor web pages can drive it.
 */
export function startFleetServer(options: FleetServerOptions) {
	const { places, vault } = options;
	const readLocal = options.readLocal ?? ((engine) => readLocalLogin(engine));
	const token = randomBytes(32).toString("base64url");
	/** Gajaes being issued, or whose issue failed and has not been dismissed. Keys are `place/name`. */
	const issuing = new Map<
		string,
		{ readonly error?: string; readonly leftover?: boolean; readonly identity?: string }
	>();
	const logins = new Map<string, LoginSession>();

	function authorized(request: Request): boolean {
		const given = Buffer.from(request.headers.get("x-fleet-token") ?? "");
		const expected = Buffer.from(token);
		return given.length === expected.length && timingSafeEqual(given, expected);
	}

	/** Asked per place, so an unreachable server never hides the others. */
	async function gajaesAt(place: string, fleet: Fleet): Promise<object> {
		const listed = await fleet.list();
		const pending: { readonly name: string; readonly state: string; readonly error?: string }[] = [];
		const hidden = new Set<string>();
		for (const [key, record] of [...issuing]) {
			if (!key.startsWith(`${place}/`)) continue;
			const name = key.slice(place.length + 1);
			const current = listed.find((gajae) => gajae.name === name);
			if (record.error === undefined) {
				pending.push({ name, state: "issuing" });
				hidden.add(name);
				continue;
			}
			if (record.leftover) {
				if (current && !(record.identity !== undefined && current.identity === record.identity)) {
					// The name now holds a machine that cannot be proven to be our leftover.
					issuing.delete(key);
					continue;
				}
				pending.push({ name, state: "failed", error: record.error });
				if (current) hidden.add(name);
				continue;
			}
			pending.push({ name, state: "failed", error: record.error });
			hidden.add(name);
		}
		const visible = listed.filter(({ name }) => !hidden.has(name)).map(({ name, state }) => ({ name, state }));
		return { gajaes: [...visible, ...pending] };
	}

	async function issue(place: string, fleet: Fleet, body: Body): Promise<object> {
		const name = gajaeName(text(body, "name"));
		const engine = oneOf(ENGINES, body, "engine");
		const key = `${place}/${name}`;
		const existing = issuing.get(key);
		if (existing && existing.error === undefined) throw new BadRequest(`${name} is being issued`);
		if (existing?.leftover) throw new BadRequest(`${name} still exists from a failed issue; delete it first`);
		issuing.set(key, {});
		// The first issue also builds the base VM, which outlasts a request; the UI polls instead.
		void fleet.issue(name, engine).then(
			() => issuing.delete(key),
			(error: Error) =>
				issuing.set(key, {
					error: error.message,
					...(error instanceof LeftoverGajaeError
						? {
								leftover: true,
								...(error.identity === undefined ? {} : { identity: error.identity }),
							}
						: {}),
				}),
		);
		return {};
	}

	async function act(
		place: string,
		fleet: Fleet,
		name: string,
		action: string,
		body: Body,
		signal: AbortSignal,
	): Promise<object> {
		gajaeName(name);
		const key = `${place}/${name}`;
		switch (action) {
			case "inspect":
				return await fleet.inspect(name);
			case "start":
				await fleet.runtime.start(name);
				return {};
			case "stop":
				await fleet.runtime.stop(name);
				return {};
			case "delete": {
				const pending = issuing.get(key);
				if (pending?.error !== undefined) {
					if (pending.leftover && pending.identity !== undefined) {
						try {
							await fleet.runtime.delete(name, pending.identity);
						} catch (error) {
							// A different machine now holds the name; never delete it from a failed row.
							if (!(error instanceof IdentityMismatchError)) throw error;
						}
					}
					issuing.delete(key);
					return {};
				}
				if (pending) throw new BadRequest(`${name} is being issued`);
				logins.get(key)?.cancel();
				await fleet.runtime.delete(name);
				return {};
			}
			case "login": {
				logins.get(key)?.cancel();
				const session = await startLogin(fleet.runtime, name, oneOf(LOGIN_METHODS, body, "method"));
				logins.set(key, session);
				// The UI learns the outcome from `inspect`; a refused login only ends the session.
				const finish = () => void (logins.get(key) === session && logins.delete(key));
				session.done.then(finish, finish);
				return session.prompt;
			}
			case "login-code": {
				const session = logins.get(key);
				if (!session) throw new BadRequest("the sign-in expired; start it again");
				session.submit(text(body, "code"));
				await session.done;
				return {};
			}
			case "copy-login": {
				const engine = oneOf(COPY_ENGINES, body, "engine");
				const secret = await readLocal(engine);
				if (secret === undefined) throw new BadRequest(`${engine} is not signed in on this computer`);
				await installLogin(fleet.runtime, name, engine, secret);
				return {};
			}
			case "api": {
				const { entry, secret } = await vault.reveal(text(body, "credential"));
				if (entry.kind !== "api") throw new BadRequest("this credential is not a custom API");
				if ((await fleet.inspect(name)).engine !== "gjc") throw new BadRequest("only a gjc gajae can use a custom API");
				await connectApi(fleet.runtime, name, JSON.parse(secret) as CustomApi);
				return {};
			}
			case "models":
				return { models: await listModels(fleet.runtime, name) };
			case "model":
				await setModel(fleet.runtime, name, text(body, "model"));
				return {};
			case "chat": {
				const chat = await openChat(fleet.runtime, name);
				// A turn can take long, or stay queued behind one the gateway holds, so the
				// wait has no deadline of its own: it ends when the user closes the chat.
				signal.addEventListener("abort", () => void chat.close(), { once: true });
				try {
					return { reply: await chat.send(text(body, "text")) };
				} finally {
					await chat.close();
				}
			}
			case "connect": {
				const { entry, secret } = await vault.reveal(text(body, "credential"));
				const owner = typeof body.owner === "string" && body.owner.trim() ? body.owner.trim() : undefined;
				await fleet.connect(name, chatCredential(entry.kind, secret), owner);
				return {};
			}
			default:
				throw new BadRequest(`unknown action: ${action}`);
		}
	}

	async function route(
		method: string,
		path: readonly string[],
		body: Body,
		signal: AbortSignal,
	): Promise<object | undefined> {
		const [resource, id, action] = path;
		if (method === "GET" && resource === "state") return { places: await places.list(), vault: await vault.list() };
		if (method === "GET" && resource === "contexts") return { contexts: await places.contexts() };
		if (resource === "gajaes" && id !== undefined) {
			const fleet = await places.fleet(id);
			const [, , name, verb] = path;
			if (method === "GET") return await gajaesAt(id, fleet);
			if (name === undefined) return await issue(id, fleet, body);
			return verb === undefined ? undefined : await act(id, fleet, name, verb, body, signal);
		}
		if (method !== "POST") return undefined;
		if (resource === "places" && id === undefined) {
			const image = typeof body.image === "string" && body.image.trim() ? { image: body.image.trim() } : {};
			await places.add({ kind: oneOf(["kube", "server"], body, "kind"), target: text(body, "target"), ...image });
			return {};
		}
		if (resource === "places" && id !== undefined && action === "delete") {
			await places.remove(id);
			return {};
		}
		if (resource === "vault" && id === undefined) {
			const kind = oneOf(CREDENTIAL_KINDS, body, "kind");
			return await vault.add(kind, text(body, "label"), secretOf(kind, body));
		}
		if (resource === "vault" && id !== undefined && action === "delete") {
			await vault.remove(id);
			return {};
		}
		if (resource === "slack-app") return { url: generateSlackManifestUrl({ appName: text(body, "name") }) };
		if (resource === "discord-invite") {
			const appId = text(body, "appId");
			if (!/^\d{15,22}$/.test(appId)) throw new BadRequest("the application ID is a 15-22 digit number");
			return { url: generateDiscordInviteUrl(appId) };
		}
		return undefined;
	}

	const server = Bun.serve({
		hostname: "127.0.0.1",
		port: options.port ?? 0,
		// Starting a VM can take longer than Bun's maximum idle timeout.
		idleTimeout: 0,
		async fetch(request) {
			const url = new URL(request.url);
			// Refusing foreign Host values stops DNS rebinding from reaching this port.
			if (url.hostname !== "127.0.0.1") return new Response(null, { status: 403 });
			if (url.pathname === "/" && request.method === "GET")
				return new Response(page as unknown as string, {
					headers: {
						"content-type": "text/html; charset=utf-8",
						"cache-control": "no-store",
						"referrer-policy": "no-referrer",
						"content-security-policy":
							"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
					},
				});
			if (!url.pathname.startsWith("/api/")) return new Response(null, { status: 404 });
			if (!authorized(request)) return Response.json({ error: "unauthorized" }, { status: 401 });
			try {
				const body = request.method === "POST" ? ((await request.json()) as Body) : {};
				const path = url.pathname.slice(5).split("/").map(decodeURIComponent);
				const result = await route(request.method, path, body, request.signal);
				return result ? Response.json(result) : new Response(null, { status: 404 });
			} catch (error) {
				const message = error instanceof Error ? error.message : String(error);
				return Response.json({ error: message }, { status: error instanceof BadRequest ? 400 : 500 });
			}
		},
	});
	return {
		/** The fragment never leaves the browser, so the token stays out of logs and referrers. */
		url: `http://127.0.0.1:${server.port}/#${token}`,
		stop: async () => {
			for (const session of logins.values()) session.cancel();
			await server.stop(true);
		},
	};
}
