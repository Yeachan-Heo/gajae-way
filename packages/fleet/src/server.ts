import { randomBytes, timingSafeEqual } from "node:crypto";
import { AVATARS } from "../../cli/src/avatar";
import { generateDiscordInviteUrl } from "../../cli/src/discord-setup";
import { generateSlackManifestUrl } from "../../cli/src/slack-setup";
import { API_FORMATS, assertCustomApi, type CustomApi, connectApi, listModels, setModel } from "./brain";
import type { AsideBridge } from "./bridge";
import { openChat } from "./chat";
import { COPY_ENGINES, type CopyEngine, installLogin, readLocalLogin } from "./credentials";
import type { ChatCredential, Fleet } from "./fleet";
import { ENGINES, LOGIN_METHODS, type LoginSession, startLogin } from "./login";
import agy from "./marks/agy.png" with { type: "file" };
import aside from "./marks/aside.png" with { type: "file" };
import claude from "./marks/claude.png" with { type: "file" };
import codex from "./marks/codex.png" with { type: "file" };
import discord from "./marks/discord.svg" with { type: "file" };
import slack from "./marks/slack.svg" with { type: "file" };
import telegram from "./marks/telegram.svg" with { type: "file" };
import {
	createSlackApp,
	discordIdOf,
	discordLinks,
	type Fetcher,
	finishSlackApp,
	prepareDiscordBot,
	SLACK_TOKEN_PAGE,
	type SlackApp,
	setSlackIcon,
	slackAppId,
	slackSetupToken,
	slackTeam,
} from "./messenger";
import { ColorBook, pictureOf } from "./picture";
import type { Places } from "./places";
import { assertGajaeName, IdentityMismatchError, LeftoverGajaeError } from "./runtime";
import { type ScreenSocket, screenCommand, screenHandlers, startScreen, stopScreen } from "./screen";
import viewer from "./screen/viewer.html";
import page from "./ui.html" with { type: "text" };
import { CREDENTIAL_KINDS, type CredentialKind, type Vault, type VaultEntry, type VaultMetadataPatch } from "./vault";

export interface FleetServerOptions {
	readonly places: Places;
	readonly vault: Vault;
	/** Absent when this computer has no Aside or cannot run VMs. */
	readonly bridge?: AsideBridge;
	/** 0 picks a free port. */
	readonly port?: number;
	readonly fetcher?: Fetcher;
	/** Where each gajae's colour is remembered; absent keeps them for this process only. */
	readonly colorsPath?: string;
	/** Told about every failed call, because the window shows only a short explanation. */
	readonly onError?: (path: string, message: string) => void;
	readonly readLocal?: (engine: CopyEngine) => Promise<string | undefined>;
}

const PICTURES: Readonly<Record<string, string>> = {
	...Object.fromEntries(Object.entries(AVATARS).map(([color, path]) => [`/mascot/${color}.jpg`, path])),
	"/mark/agy.png": agy,
	"/mark/aside.png": aside,
	"/mark/claude.png": claude,
	"/mark/codex.png": codex,
	"/mark/discord.svg": discord,
	"/mark/slack.svg": slack,
	"/mark/telegram.svg": telegram,
};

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

function slackSecret(secret: string): { botToken: string; appToken: string; owner?: string } {
	const parsed = JSON.parse(secret) as Record<string, unknown>;
	if (typeof parsed.botToken !== "string" || typeof parsed.appToken !== "string")
		throw new Error("this Slack credential is incomplete");
	return {
		botToken: parsed.botToken,
		appToken: parsed.appToken,
		...(typeof parsed.owner === "string" && parsed.owner ? { owner: parsed.owner } : {}),
	};
}

function chatCredential(kind: CredentialKind, secret: string): ChatCredential {
	if (kind === "slack") {
		const { botToken, appToken } = slackSecret(secret);
		return { platform: "slack", botToken, appToken };
	}
	if (kind === "api" || kind === "slack-setup") throw new BadRequest("this credential is not for a chat platform");
	return { platform: kind, token: secret };
}

/**
 * The control plane: issue, sign in, connect, stop and delete gajaes. It binds
 * loopback only and every API call needs the token from the launch URL, so
 * neither other local users nor web pages can drive it.
 */
export function startFleetServer(options: FleetServerOptions) {
	const { places, vault, bridge } = options;
	const readLocal = options.readLocal ?? ((engine) => readLocalLogin(engine));
	const token = randomBytes(32).toString("base64url");
	/** Gajaes being issued, or whose issue failed and has not been dismissed. Keys are `place/name`. */
	const issuing = new Map<
		string,
		{ readonly error?: string; readonly leftover?: boolean; readonly identity?: string }
	>();
	const logins = new Map<string, LoginSession>();
	/** How the latest sign-in of a gajae ended; absent while one is still waiting for the person. */
	const signIns = new Map<string, "done" | "failed">();
	const colors = new ColorBook(options.colorsPath);
	const fetcher = options.fetcher ?? ((input, init) => fetch(input, init));
	/** Slack apps waiting for their workspace's approval, by OAuth state. */
	type SlackApproval = {
		readonly key: string;
		readonly app: SlackApp;
		readonly generation: number;
		finished?: Awaited<ReturnType<typeof finishSlackApp>>;
		credentialId?: string;
	};
	const approvals = new Map<string, SlackApproval>();
	/** Slack apps being created right now. Keys are `place/name`; conflicting tokens are refused, not shared. */
	const creating = new Map<string, { readonly token: string | undefined; readonly promise: Promise<object> }>();
	/** Bumped per gajae when deleted, reissued, or given a newer Slack app. */
	const slackGenerations = new Map<string, number>();
	const slackGeneration = (key: string): number => slackGenerations.get(key) ?? 0;
	/** Keys whose old Slack associations still need cleanup before any saved credential is trusted. */
	const slackCleanup = new Set<string>();
	/** Superseded credentials whose detach failed and must be retried before reusing any saved credential. */
	const slackStaleCredentials = new Set<string>();

	async function slackTokens(fleet: Fleet, name: string) {
		const script =
			'cd "$HOME/.gajaeway/secrets" 2>/dev/null && cat slack-bot-token slack-app-token 2>/dev/null || true';
		const { exitCode, stdout } = await fleet.runtime.exec(name, ["sh", "-c", script]);
		if (exitCode !== 0) throw new Error(`${name}: could not look for its Slack app`);
		const [botToken, appToken] = stdout.split("\n");
		return botToken && appToken ? { botToken, appToken } : undefined;
	}

	function clearApprovals(key: string): void {
		for (const [state, approval] of approvals) if (approval.key === key) approvals.delete(state);
	}

	/** Invalidates pending and in-flight Slack work for a deleted or replaced gajae. */
	function invalidateSlack(key: string): void {
		clearApprovals(key);
		creating.delete(key);
		slackGenerations.set(key, slackGeneration(key) + 1);
	}

	function assertSlackGeneration(key: string, generation: number, name: string): void {
		if (slackGeneration(key) !== generation) throw new BadRequest(`${name} changed while connecting Slack`);
	}

	async function assertApprovalCurrent(
		key: string,
		state: string,
		approval: SlackApproval,
		name: string,
	): Promise<void> {
		if (approval.generation === slackGeneration(key)) return;
		if (approvals.get(state) === approval) approvals.delete(state);
		if (approval.credentialId) {
			try {
				await vault.update(approval.credentialId, { gajae: null, pending: false });
			} catch (error) {
				slackStaleCredentials.add(approval.credentialId);
				options.onError?.(`${key} slack cleanup`, (error as Error).message);
				throw error;
			}
		}
		throw new BadRequest(`${name} changed while connecting Slack`);
	}

	/** Saves an approved pair and associates it with its gajae until delivery succeeds. */
	async function rememberSlackApproval(
		key: string,
		app: SlackApp,
		finished: Awaited<ReturnType<typeof finishSlackApp>>,
	): Promise<string> {
		const stored = { botToken: finished.botToken, appToken: app.appToken, owner: finished.owner };
		const entry = await vault.add("slack", `${finished.team.slice(0, 40)} · ${app.appId}`, JSON.stringify(stored), {
			gajae: key,
			pending: true,
		});
		return entry.id;
	}

	/** Marks the delivered credential current and detaches only older superseded credentials atomically. */
	async function settleSlack(key: string, credentialId: string): Promise<void> {
		const entries = await vault.list();
		const position = entries.findIndex((entry) => entry.id === credentialId);
		if (position < 0) throw new Error(`no such credential: ${credentialId}`);
		const patches: VaultMetadataPatch[] = [{ id: credentialId, pending: false }];
		for (const [index, entry] of entries.entries()) {
			if (index >= position || entry.kind !== "slack" || entry.gajae !== key) continue;
			patches.push({ id: entry.id, gajae: null, pending: false });
		}
		await vault.updateMany(patches);
		slackCleanup.delete(key);
	}

	/** Removes saved associations from a deleted gajae's Slack credentials atomically. */
	async function forgetSlack(key: string): Promise<void> {
		const entries = (await vault.list()).filter((entry) => entry.kind === "slack" && entry.gajae === key);
		if (entries.length === 0) return;
		await vault.updateMany(entries.map((entry) => ({ id: entry.id, gajae: null, pending: false })));
	}

	async function cleanupSlack(key: string): Promise<void> {
		try {
			await forgetSlack(key);
			slackCleanup.delete(key);
		} catch (error) {
			slackCleanup.add(key);
			throw error;
		}
	}

	type SavedSlack = {
		readonly id: string;
		readonly botToken: string;
		readonly appToken: string;
		readonly owner?: string;
		readonly team: string;
	};

	async function resolveSlackEntry(entry: VaultEntry): Promise<SavedSlack | undefined> {
		let secret: string;
		try {
			secret = (await vault.reveal(entry.id)).secret;
		} catch (error) {
			const message = (error as Error).message;
			if (message.startsWith("no such credential") || message.includes("missing from the OS keychain"))
				return undefined;
			throw error;
		}
		let parsed: ReturnType<typeof slackSecret>;
		try {
			parsed = slackSecret(secret);
		} catch {
			return undefined;
		}
		const team = await slackTeam(fetcher, parsed.botToken, parsed.appToken);
		return team === undefined ? undefined : { id: entry.id, ...parsed, team };
	}

	/** Newest approved credential for this gajae; only a pending newest approval supersedes installed tokens. */
	async function savedSlack(key: string): Promise<{ readonly pending: boolean; readonly resolved?: SavedSlack }> {
		for (const id of [...slackStaleCredentials]) {
			try {
				await vault.update(id, { gajae: null, pending: false });
				slackStaleCredentials.delete(id);
			} catch (error) {
				if ((error as Error).message.startsWith("no such credential")) {
					slackStaleCredentials.delete(id);
					continue;
				}
				throw error;
			}
		}
		if (slackCleanup.has(key)) await cleanupSlack(key);
		const entries = (await vault.list())
			.map((entry, position) => ({ entry, position }))
			.filter(({ entry }) => entry.kind === "slack" && entry.gajae === key)
			.sort((a, b) => b.entry.createdAt.localeCompare(a.entry.createdAt) || b.position - a.position);
		const newest = entries[0]?.entry;
		return newest
			? { pending: newest.pending === true, resolved: await resolveSlackEntry(newest) }
			: { pending: false };
	}

	/** Connects with the app this gajae already has, so that connecting again never makes another one. */
	async function reuseSlack(key: string, fleet: Fleet, name: string): Promise<object> {
		const generation = slackGeneration(key);
		const waiting = [...approvals].findLast(([, approval]) => approval.key === key);
		const approved = waiting?.[1].finished;
		if (waiting && approved) {
			const [state, approval] = waiting;
			await assertApprovalCurrent(key, state, approval, name);
			if (!approval.credentialId) approval.credentialId = await rememberSlackApproval(key, approval.app, approved);
			await assertApprovalCurrent(key, state, approval, name);
			await fleet.connect(
				name,
				{ platform: "slack", botToken: approved.botToken, appToken: approval.app.appToken },
				approved.owner,
			);
			await assertApprovalCurrent(key, state, approval, name);
			await settleSlack(key, approval.credentialId);
			await assertApprovalCurrent(key, state, approval, name);
			if (approvals.get(state) === approval) approvals.delete(state);
			return { step: "connected", team: approved.team };
		}
		assertSlackGeneration(key, generation, name);
		const saved = await savedSlack(key);
		assertSlackGeneration(key, generation, name);
		// A pending approved credential is the latest workspace choice, even if the gajae still holds
		// old tokens. If Slack rejects that credential, do not resurrect an older workspace.
		if (saved.pending) {
			if (saved.resolved) {
				await fleet.connect(
					name,
					{ platform: "slack", botToken: saved.resolved.botToken, appToken: saved.resolved.appToken },
					saved.resolved.owner,
				);
				assertSlackGeneration(key, generation, name);
				await settleSlack(key, saved.resolved.id);
				assertSlackGeneration(key, generation, name);
				return { step: "connected", team: saved.resolved.team };
			}
			// The newest approved app is unusable; an unapproved one may still be waiting.
			if (waiting) return { step: "approve", url: waiting[1].app.approveUrl };
			return { step: "none" };
		}
		const tokens = await slackTokens(fleet, name);
		const team = tokens && (await slackTeam(fetcher, tokens.botToken, tokens.appToken));
		assertSlackGeneration(key, generation, name);
		if (tokens && team !== undefined) {
			// Its owner is already recorded in the gajae and stays.
			await fleet.connect(name, { platform: "slack", ...tokens });
			assertSlackGeneration(key, generation, name);
			return { step: "connected", team };
		}
		// Without a working app, one that was made but not approved yet is next in line.
		if (waiting) return { step: "approve", url: waiting[1].app.approveUrl };
		// Restarting clears in-memory approvals; the saved pair must be recovered before answering
		// none, which would make the UI create a duplicate app.
		if (saved.resolved) {
			await fleet.connect(
				name,
				{ platform: "slack", botToken: saved.resolved.botToken, appToken: saved.resolved.appToken },
				saved.resolved.owner,
			);
			assertSlackGeneration(key, generation, name);
			return { step: "connected", team: saved.resolved.team };
		}
		return { step: "none" };
	}

	/** Without a token from this person, now or earlier, the answer says where to get one. */
	async function startSlack(
		key: string,
		fleet: Fleet,
		name: string,
		copied: string | undefined,
		generation: number,
	): Promise<object> {
		const saved = (await vault.list()).find((entry) => entry.kind === "slack-setup");
		const source = copied ?? (saved && (await vault.reveal(saved.id)).secret);
		if (!source) return { step: "token", url: SLACK_TOKEN_PAGE };
		let token: Awaited<ReturnType<typeof slackSetupToken>>;
		try {
			token = await slackSetupToken(fetcher, source);
		} catch (error) {
			if (copied || !saved) throw error;
			// The saved one was revoked or used elsewhere, so a new one is needed.
			await vault.remove(saved.id);
			return { step: "token", url: SLACK_TOKEN_PAGE };
		}
		// Stored before anything else can fail: the one just used no longer works.
		if (token.refresh) {
			if (saved) await vault.replace(saved.id, token.refresh);
			else await vault.add("slack-setup", "Slack", token.refresh);
		}
		const state = randomBytes(24).toString("base64url");
		const app = await createSlackApp(fetcher, token.access, name, state);
		assertSlackGeneration(key, generation, name);
		// A newly created app supersedes any earlier approval or in-flight Slack work for this gajae.
		const nextGeneration = generation + 1;
		slackGenerations.set(key, nextGeneration);
		clearApprovals(key);
		approvals.set(state, { key, app, generation: nextGeneration });
		// A missing picture must not cost the connection.
		await pictureOf(fleet.runtime, name, (await colors.all()).get(key) ?? "coral")
			.then((picture) => setSlackIcon(fetcher, token.access, app.appId, picture))
			.catch((error: Error) => options.onError?.(`${key} slack icon`, error.message));
		return { step: "approve", url: app.approveUrl };
	}

	function authorized(value: string | null): boolean {
		const given = Buffer.from(value ?? "");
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
					// Its colour is its own too, and is learned when it is inspected.
					await colors.set(key, undefined);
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
		const known = await colors.all();
		return {
			gajaes: [...visible, ...pending].map((gajae) => {
				const color = known.get(`${place}/${gajae.name}`);
				return color ? { ...gajae, color } : gajae;
			}),
		};
	}

	async function issue(place: string, fleet: Fleet, body: Body): Promise<object> {
		const name = gajaeName(text(body, "name"));
		const engine = oneOf(ENGINES, body, "engine");
		const key = `${place}/${name}`;
		const existing = issuing.get(key);
		if (existing && existing.error === undefined) throw new BadRequest(`${name} is being issued`);
		if (existing?.leftover) throw new BadRequest(`${name} still exists from a failed issue; delete it first`);
		issuing.set(key, {});
		const color = await colors.claim(key, name);
		// The first issue also builds the base VM, which outlasts a request; the UI polls instead.
		void fleet.issue(name, engine, undefined, color).then(
			async () => {
				// A new gajae under this name starts with no Slack approval inherited from an earlier one.
				invalidateSlack(key);
				await cleanupSlack(key).catch((error: Error) => options.onError?.(`${key} slack cleanup`, error.message));
				issuing.delete(key);
			},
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
			case "inspect": {
				const detail = await fleet.inspect(name);
				if (detail.color) await colors.set(key, detail.color);
				return {
					...detail,
					...(signIns.has(key) ? { signIn: signIns.get(key) } : {}),
					...(place === "local" && bridge ? { aside: bridge.connected(name) } : {}),
				};
			}
			case "start":
				await fleet.runtime.start(name);
				return {};
			case "stop":
				await fleet.runtime.stop(name);
				return {};
			case "delete": {
				const pending = issuing.get(key);
				if (pending?.error !== undefined) {
					invalidateSlack(key);
					// Cleanup runs before the irreversible machine deletion so a failure can be retried.
					await cleanupSlack(key);
					if (pending.leftover && pending.identity !== undefined) {
						try {
							await fleet.runtime.delete(name, pending.identity);
						} catch (error) {
							// A different machine now holds the name; never delete it from a failed row.
							if (!(error instanceof IdentityMismatchError)) throw error;
						}
					}
					issuing.delete(key);
					await colors.set(key, undefined);
					return {};
				}
				if (pending) throw new BadRequest(`${name} is being issued`);
				logins.get(key)?.cancel();
				invalidateSlack(key);
				await cleanupSlack(key);
				await fleet.runtime.delete(name);
				await colors.set(key, undefined);
				return {};
			}
			case "login": {
				logins.get(key)?.cancel();
				signIns.delete(key);
				const session = await startLogin(fleet.runtime, name, oneOf(LOGIN_METHODS, body, "method"));
				logins.set(key, session);
				// The UI learns the outcome from `inspect`. A session that a newer one replaced has none.
				const finish = (outcome: "done" | "failed") => () => {
					if (logins.get(key) !== session) return;
					logins.delete(key);
					signIns.set(key, outcome);
				};
				session.done.then(finish("done"), finish("failed"));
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
			case "screen":
				return { started: await startScreen(fleet.runtime, name) };
			case "screen-stop":
				await stopScreen(fleet.runtime, name);
				return {};
			case "engine":
				logins.get(key)?.cancel();
				signIns.delete(key);
				await fleet.changeEngine(name, oneOf(ENGINES, body, "engine"));
				// The engine did change, so a browser that is not back yet must not report a failure.
				if (place === "local")
					await bridge?.reconnect(name).catch((error: Error) => options.onError?.(`${key} aside`, error.message));
				return {};
			case "models":
				return { models: await listModels(fleet.runtime, name, (await fleet.inspect(name)).engine) };
			case "model":
				await setModel(
					fleet.runtime,
					name,
					(await fleet.inspect(name)).engine,
					body.model === "" ? undefined : text(body, "model"),
				);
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
			case "slack-info": {
				const tokens = await slackTokens(fleet, name);
				const team = tokens && (await slackTeam(fetcher, tokens.botToken, tokens.appToken));
				return { ...(team ? { team } : {}), ...(tokens ? { appId: slackAppId(tokens.appToken) } : {}) };
			}
			case "slack-reuse":
				return await reuseSlack(key, fleet, name);
			case "slack": {
				const raw = typeof body.token === "string" ? body.token.trim() : "";
				const token = raw || undefined;
				const current = creating.get(key);
				if (current) {
					// Only identical intentions share one app; another workspace token gets refused and can retry.
					if (current.token !== token)
						throw new BadRequest(`${name} is already being connected to another Slack workspace`);
					return await current.promise;
				}
				const generation = slackGeneration(key);
				const started = startSlack(key, fleet, name, token, generation).finally(() => {
					if (creating.get(key)?.promise === started) creating.delete(key);
				});
				creating.set(key, { token, promise: started });
				return await started;
			}
			case "slack-approved": {
				const state = text(body, "state");
				const approval = approvals.get(state);
				if (approval?.key !== key) throw new BadRequest("this approval was not started here; connect Slack again");
				const { app } = approval;
				// Slack accepts a code once. Keeping the result lets a failed connection or vault write be tried
				// again with the same app instead of creating another one.
				let finished = approval.finished;
				if (!finished) {
					finished = await finishSlackApp(fetcher, app, text(body, "code"));
					approval.finished = finished;
				}
				await assertApprovalCurrent(key, state, approval, name);
				if (!approval.credentialId) approval.credentialId = await rememberSlackApproval(key, app, finished);
				await assertApprovalCurrent(key, state, approval, name);
				await fleet.connect(
					name,
					{ platform: "slack", botToken: finished.botToken, appToken: app.appToken },
					finished.owner,
				);
				await assertApprovalCurrent(key, state, approval, name);
				await settleSlack(key, approval.credentialId);
				await assertApprovalCurrent(key, state, approval, name);
				if (approvals.get(state) === approval) approvals.delete(state);
				return { team: finished.team };
			}
			case "discord-links": {
				// Only the first part of the token leaves the gajae; it is the bot's public id.
				const script = 'cut -d. -f1 "$HOME/.gajaeway/secrets/discord-token"';
				const { stdout } = await fleet.runtime.exec(name, ["sh", "-c", script]);
				// Asked from inside the gajae, so its token stays there. Without an answer the links still work.
				const ask = `printf 'header = "Authorization: Bot %s"\\n' "$(cat "$HOME/.gajaeway/secrets/discord-token")" | curl -sf -m 10 -K - https://discord.com/api/v10/users/@me/guilds | jq -c '[.[].name]'`;
				const guilds = await fleet.runtime.exec(name, ["sh", "-c", ask]);
				const servers = guilds.exitCode === 0 && guilds.stdout.trim() ? { servers: JSON.parse(guilds.stdout) } : {};
				return { ...discordLinks(discordIdOf(stdout.trim())), ...servers };
			}
			case "discord": {
				const token = text(body, "token");
				const bot = await prepareDiscordBot(fetcher, token);
				await fleet.connect(name, { platform: "discord", token });
				const known = (await vault.list()).filter((entry) => entry.kind === "discord" && entry.label === bot.name);
				for (const { id } of known) await vault.remove(id);
				await vault.add("discord", bot.name, token);
				return bot;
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
		if (method === "GET" && resource === "state")
			return {
				places: await places.list(),
				vault: await vault.list(),
				...(bridge ? { aside: await bridge.enabled() } : {}),
			};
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
		if (resource === "aside" && bridge) {
			if (typeof body.enabled !== "boolean") throw new BadRequest("enabled must be true or false");
			await bridge.setEnabled(body.enabled);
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
		development: false,
		// Static and the same for everyone; it can do nothing without the token in its address.
		routes: { "/viewer": viewer },
		websocket: { ...screenHandlers, data: {} as ScreenSocket, idleTimeout: 0, maxPayloadLength: 1024 * 1024 },
		async fetch(request, http) {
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
							"default-src 'none'; img-src 'self' data:; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
					},
				});
			// Brand artwork, the same pictures the bots wear; nothing here is private.
			if (Object.hasOwn(PICTURES, url.pathname))
				return new Response(Bun.file(PICTURES[url.pathname] as string), {
					headers: { "cache-control": "max-age=86400" },
				});
			if (url.pathname.startsWith("/screen/")) {
				// A browser cannot set headers on a WebSocket, so here the token is in the address.
				if (!authorized(url.searchParams.get("token"))) return new Response(null, { status: 401 });
				const [place = "", name = ""] = url.pathname.slice(8).split("/").map(decodeURIComponent);
				try {
					const command = await screenCommand((await places.fleet(place)).runtime, gajaeName(name));
					if (http.upgrade(request, { data: { command } })) return undefined;
				} catch {
					// An unknown place or name is answered like any other bad request.
				}
				return new Response(null, { status: 400 });
			}
			if (!url.pathname.startsWith("/api/")) return new Response(null, { status: 404 });
			if (!authorized(request.headers.get("x-fleet-token")))
				return Response.json({ error: "unauthorized" }, { status: 401 });
			try {
				const body = request.method === "POST" ? ((await request.json()) as Body) : {};
				const path = url.pathname.slice(5).split("/").map(decodeURIComponent);
				const result = await route(request.method, path, body, request.signal);
				return result ? Response.json(result) : new Response(null, { status: 404 });
			} catch (error) {
				const message = error instanceof Error ? error.message : String(error);
				options.onError?.(url.pathname, message);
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
