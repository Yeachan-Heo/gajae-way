import { randomBytes, timingSafeEqual } from "node:crypto";
import {
	API_KEY_PROVIDERS,
	type ApiKeyProvider,
	LOGIN_PROVIDERS,
	type LoginProvider,
	type LoginSession,
} from "./ai-account";
import { generateDiscordInviteUrl } from "./discord-setup";
import { effectiveGatewaySocketPath } from "./gateway-status";
import { onboardingPage } from "./onboarding-page";
import { effectiveRestartState, launchRestartStack, readRestartReceipt, renderRestartReceipt } from "./restart-stack";
import { readServiceEngineConfig } from "./services";
import { configureAdapters, enabledAdapters, type FetchLike, redact, type SetupTokens } from "./setup";
import { slackAppCreationUrl } from "./slack-setup";
import { openStack, type Stack, type UpOptions } from "./up";

/**
 * The browser setup page behind `gajaeway up` and `gajaeway login`.
 *
 * It accepts credentials and starts services, so it listens on loopback only,
 * for as long as setup takes, and every API call must carry the one-time key
 * from the printed URL's fragment. The Host check stops DNS rebinding, and no
 * response ever contains a token.
 */

export interface OnboardingState {
	/** The gateway was already running: only the AI account can be changed here. */
	readonly running: boolean;
	readonly slackAppUrl: string;
	readonly account: {
		readonly status: "preparing" | "needed" | "login" | "checking" | "ready" | "failed";
		readonly loginUrl?: string;
		readonly error?: string;
	};
	readonly chat: {
		readonly status: "needed" | "checking" | "ready";
		readonly adapters: readonly string[];
		readonly discordInviteUrl?: string;
		readonly error?: string;
	};
	readonly launch: {
		readonly status: "idle" | "running" | "done" | "failed";
		readonly step?: string;
		readonly error?: string;
	};
}

type Mutable<T> = { -readonly [K in keyof T]: T[K] };

const MAX_BODY_BYTES = 16 * 1024;
const RESTART_POLL_MS = 1_000;
const RESTART_TIMEOUT_MS = 600_000;

class BadRequest extends Error {}

function text(body: Record<string, unknown>, field: string): string {
	const value = body[field];
	return typeof value === "string" ? value.trim() : "";
}

export interface OnboardingOptions extends UpOptions {
	/** Restarts a running stack so it picks up the new account; tests replace it. */
	readonly restart?: (stack: Stack) => Promise<void>;
}

export class Onboarding {
	readonly #options: OnboardingOptions;
	readonly #stack: Stack;
	readonly #state: {
		running: boolean;
		slackAppUrl: string;
		account: Mutable<OnboardingState["account"]>;
		chat: Mutable<OnboardingState["chat"]>;
		launch: Mutable<OnboardingState["launch"]>;
	};
	#login: LoginSession | undefined;
	/** Chosen before config.json exists; written once the chat step creates it. */
	#pendingModel: string | undefined;
	readonly #done = Promise.withResolvers<void>();

	private constructor(options: OnboardingOptions, stack: Stack, running: boolean, adapters: readonly string[]) {
		this.#options = options;
		this.#stack = stack;
		this.#state = {
			running,
			slackAppUrl: slackAppCreationUrl(),
			account: { status: "preparing" },
			chat: { status: adapters.length > 0 ? "ready" : "needed", adapters },
			launch: { status: "idle" },
		};
	}

	static async open(options: OnboardingOptions): Promise<Onboarding> {
		if ((await readServiceEngineConfig(options.home)).engine === "agy")
			throw new Error('this home uses engine "agy", which signs in through the Antigravity CLI itself');
		let onboarding: Onboarding | undefined;
		const stack = await openStack({
			...options,
			log: (line) => {
				if (onboarding && onboarding.#state.launch.status === "running") onboarding.#state.launch.step = line;
			},
		});
		const { up } = await stack.observe();
		onboarding = new Onboarding(options, stack, up, await enabledAdapters(options.home));
		return onboarding;
	}

	get state(): OnboardingState {
		const { account } = this.#state;
		return account.status === "login" && this.#login?.url
			? { ...this.#state, account: { ...account, loginUrl: this.#login.url } }
			: this.#state;
	}

	/** Resolves once the bot is running. */
	get finished(): Promise<void> {
		return this.#done.promise;
	}

	async prepare(): Promise<void> {
		this.#state.account = { status: "preparing" };
		try {
			await this.#stack.account.prepare();
			this.#state.account = { status: "needed" };
		} catch (error) {
			this.#state.account = { status: "failed", error: message(error) };
		}
	}

	async startLogin(provider: LoginProvider): Promise<void> {
		this.#requireAccountIdle();
		this.#state.account = { status: "login" };
		try {
			const login = await this.#stack.account.login(provider);
			this.#login = login;
			void login.finished.then(async () => {
				if (this.#login !== login) return;
				this.#login = undefined;
				if (login.status !== "done") {
					this.#state.account = { status: "needed", error: login.error ?? "sign-in did not finish" };
					return;
				}
				await this.#adopt(await this.#stack.account.modelFor(provider, LOGIN_PROVIDERS[provider].model));
			});
		} catch (error) {
			this.#state.account = { status: "needed", error: message(error) };
		}
	}

	submitLoginCode(code: string): void {
		if (!this.#login) throw new BadRequest("no sign-in is in progress");
		if (code === "") throw new BadRequest("the code is empty");
		this.#login.submitCode(code);
	}

	cancelLogin(): void {
		const login = this.#login;
		if (!login) return;
		this.#login = undefined;
		login.cancel();
		this.#state.account = { status: "needed" };
	}

	async useApiKey(provider: ApiKeyProvider, key: string): Promise<void> {
		this.#requireAccountIdle();
		this.#state.account = { status: "checking" };
		try {
			const { check, model } = await this.#stack.account.useApiKey(provider, key);
			if (!check.ok) this.#state.account = { status: "needed", error: check.reason };
			else await this.#accept(model);
		} catch (error) {
			this.#state.account = { status: "needed", error: redact(message(error), [key]) };
		}
	}

	/** Uses the API keys and model settings that were copied from the operator's own GJC. */
	async useExisting(): Promise<void> {
		this.#requireAccountIdle();
		await this.#adopt(undefined);
	}

	async #adopt(model: string | undefined): Promise<void> {
		this.#state.account = { status: "checking" };
		try {
			const check = await this.#stack.account.check(model);
			if (check.ok) await this.#accept(model);
			else this.#state.account = { status: "needed", error: check.reason };
		} catch (error) {
			this.#state.account = { status: "needed", error: message(error) };
		}
	}

	async #accept(model: string | undefined): Promise<void> {
		this.#pendingModel = model !== undefined && !(await this.#stack.account.saveModel(model)) ? model : undefined;
		this.#state.account = { status: "ready" };
	}

	#requireAccountIdle(): void {
		if (!["needed", "ready"].includes(this.#state.account.status) || this.#state.launch.status === "running")
			throw new BadRequest("the account step is busy");
	}

	/** People the operator can pick themselves from, instead of hunting for a member id. */
	async slackPeople(botToken: string): Promise<readonly { readonly id: string; readonly name: string }[]> {
		if (!botToken.startsWith("xoxb-")) throw new BadRequest("the bot token must start with xoxb-");
		const fetcher: FetchLike = this.#options.fetch ?? ((input, init) => fetch(input, init));
		const people: { id: string; name: string }[] = [];
		let cursor = "";
		// Ten pages cover 2,000 accounts; beyond that the member id field remains.
		for (let page = 0; page < 10; page++) {
			const response = await fetcher("https://slack.com/api/users.list", {
				method: "POST",
				headers: { authorization: `Bearer ${botToken}`, "content-type": "application/x-www-form-urlencoded" },
				body: new URLSearchParams({ limit: "200", ...(cursor ? { cursor } : {}) }).toString(),
				signal: AbortSignal.timeout(15_000),
			}).catch((error: unknown) => {
				throw new BadRequest(redact(`could not reach Slack: ${message(error)}`, [botToken]));
			});
			const body = (await response.json().catch(() => ({}))) as {
				ok?: boolean;
				error?: string;
				members?: {
					id: string;
					deleted?: boolean;
					is_bot?: boolean;
					real_name?: string;
					name?: string;
					profile?: { display_name?: string };
				}[];
				response_metadata?: { next_cursor?: string };
			};
			if (body.ok !== true) throw new BadRequest(`Slack refused the bot token (${body.error ?? response.status})`);
			for (const member of body.members ?? [])
				if (!member.deleted && !member.is_bot && member.id !== "USLACKBOT")
					people.push({
						id: member.id,
						name: member.profile?.display_name || member.real_name || member.name || member.id,
					});
			cursor = body.response_metadata?.next_cursor ?? "";
			if (!cursor) break;
		}
		return people.sort((left, right) => left.name.localeCompare(right.name));
	}

	async connectChat(tokens: SetupTokens, owners: readonly string[]): Promise<void> {
		if (this.#state.running) throw new BadRequest("the bot is already running; use gajaeway setup to change its chat");
		if (this.#state.chat.status === "checking" || this.#state.launch.status === "running")
			throw new BadRequest("the chat step is busy");
		if (!tokens.slack && !tokens.discord) throw new BadRequest("connect Slack or Discord");
		const previous = this.#state.chat;
		this.#state.chat = { status: "checking", adapters: previous.adapters };
		try {
			const identities = await configureAdapters(tokens, owners, { ...this.#options, log: () => {} });
			if (this.#pendingModel !== undefined && (await this.#stack.account.saveModel(this.#pendingModel)))
				this.#pendingModel = undefined;
			const appId = identities.find((identity) => identity.platform === "discord")?.appId;
			const inviteUrl = appId ? generateDiscordInviteUrl(appId) : previous.discordInviteUrl;
			this.#state.chat = {
				status: "ready",
				adapters: await enabledAdapters(this.#options.home),
				...(inviteUrl ? { discordInviteUrl: inviteUrl } : {}),
			};
		} catch (error) {
			this.#state.chat = {
				...previous,
				status: previous.adapters.length > 0 ? "ready" : "needed",
				error: message(error),
			};
		}
	}

	async launch(): Promise<void> {
		if (this.#state.account.status !== "ready" || this.#state.chat.status !== "ready")
			throw new BadRequest("finish the account and chat steps first");
		if (["running", "done"].includes(this.#state.launch.status)) throw new BadRequest("already started");
		this.#state.launch = { status: "running" };
		try {
			if (this.#state.running)
				await (this.#options.restart ?? ((stack) => restartRunningStack(this.#options, stack)))(this.#stack);
			else {
				await this.#stack.start();
				await this.#stack.startFirstDay();
			}
			this.#state.launch = { status: "done" };
			this.#done.resolve();
		} catch (error) {
			this.#state.launch = { status: "failed", error: message(error) };
		}
	}

	close(): void {
		this.cancelLogin();
	}
}

/** A running stack keeps its old sign-in until its session hosts are replaced, after the usual drain. */
async function restartRunningStack(options: OnboardingOptions, stack: Stack): Promise<void> {
	const gatewaySocketPath = await effectiveGatewaySocketPath(options.home);
	const { receipt } = await launchRestartStack({
		home: options.home,
		platform: stack.platform,
		binDir: stack.binDir,
		launchAgentsDir: stack.launchAgentsDir,
		...(gatewaySocketPath === undefined ? {} : { gatewaySocketPath }),
	});
	const deadline = Date.now() + RESTART_TIMEOUT_MS;
	for (;;) {
		const current = await readRestartReceipt(options.home);
		if (current?.id === receipt.id) {
			const state = await effectiveRestartState(current, options.home);
			if (state === "ok") break;
			if (state !== "queued" && state !== "running") throw new Error(renderRestartReceipt(current, state).join("\n"));
		}
		if (Date.now() >= deadline) throw new Error("the restart did not finish; see gajaeway ops restart-stack --status");
		await Bun.sleep(RESTART_POLL_MS);
	}
	await stack.waitUntilConnected();
}

function message(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

export interface OnboardingServer {
	/** Contains the one-time key; anyone who has it can configure this home. */
	readonly url: string;
	readonly port: number;
	stop(): Promise<void>;
}

export function serveOnboarding(onboarding: Onboarding, port = 0): OnboardingServer {
	const key = randomBytes(32).toString("hex");
	const json = (value: unknown, status = 200) =>
		Response.json(value, { status, headers: { "cache-control": "no-store" } });
	const authorized = (request: Request) => {
		const given = Buffer.from(request.headers.get("x-setup-key") ?? "");
		return given.length === key.length && timingSafeEqual(given, Buffer.from(key));
	};
	const act = async (path: string, body: Record<string, unknown>): Promise<unknown> => {
		switch (path) {
			case "/api/prepare":
				if (onboarding.state.account.status === "failed") void onboarding.prepare();
				return {};
			case "/api/account/login": {
				const provider = text(body, "provider");
				if (!Object.hasOwn(LOGIN_PROVIDERS, provider)) throw new BadRequest("unknown provider");
				await onboarding.startLogin(provider as LoginProvider);
				return {};
			}
			case "/api/account/code":
				onboarding.submitLoginCode(text(body, "code"));
				return {};
			case "/api/account/cancel":
				onboarding.cancelLogin();
				return {};
			case "/api/account/key": {
				const provider = text(body, "provider");
				if (!Object.hasOwn(API_KEY_PROVIDERS, provider)) throw new BadRequest("unknown provider");
				await onboarding.useApiKey(provider as ApiKeyProvider, text(body, "key"));
				return {};
			}
			case "/api/account/existing":
				await onboarding.useExisting();
				return {};
			case "/api/chat/slack-people":
				return { people: await onboarding.slackPeople(text(body, "slackBotToken")) };
			case "/api/chat": {
				const botToken = text(body, "slackBotToken");
				const appToken = text(body, "slackAppToken");
				const discord = text(body, "discordToken");
				if (Boolean(botToken) !== Boolean(appToken)) throw new BadRequest("Slack needs both tokens");
				const owner = text(body, "slackOwnerId");
				if (botToken && !/^[UW][A-Z0-9]{2,}$/.test(owner)) throw new BadRequest("choose who you are in Slack");
				await onboarding.connectChat(
					{
						...(botToken ? { slack: { botToken, appToken } } : {}),
						...(discord ? { discord: { token: discord } } : {}),
					},
					botToken ? [owner] : [],
				);
				return {};
			}
			case "/api/launch":
				// Reported through the state; starting takes longer than a request should.
				void onboarding.launch().catch(() => {});
				return {};
			default:
				return undefined;
		}
	};
	const server = Bun.serve({
		hostname: "127.0.0.1",
		port,
		// A model check may take its full 90 seconds inside one request.
		idleTimeout: 120,
		maxRequestBodySize: MAX_BODY_BYTES,
		async fetch(request, self) {
			const url = new URL(request.url);
			const host = request.headers.get("host");
			if (host !== `127.0.0.1:${self.port}` && host !== `localhost:${self.port}`)
				return new Response("forbidden", { status: 403 });
			if (url.pathname === "/" && request.method === "GET") {
				const nonce = randomBytes(16).toString("base64");
				return new Response(onboardingPage(nonce), {
					headers: {
						"content-type": "text/html; charset=utf-8",
						"cache-control": "no-store",
						"referrer-policy": "no-referrer",
						"x-content-type-options": "nosniff",
						"content-security-policy": `default-src 'none'; style-src 'nonce-${nonce}'; script-src 'nonce-${nonce}'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'`,
					},
				});
			}
			if (!url.pathname.startsWith("/api/")) return new Response("not found", { status: 404 });
			if (!authorized(request)) return json({ error: "open the link printed in the terminal again" }, 401);
			if (url.pathname === "/api/state" && request.method === "GET") return json(onboarding.state);
			if (request.method !== "POST") return json({ error: "not found" }, 404);
			try {
				const body: unknown = await request.json().catch(() => undefined);
				if (typeof body !== "object" || body === null || Array.isArray(body))
					throw new BadRequest("the body must be a JSON object");
				const result = await act(url.pathname, body as Record<string, unknown>);
				if (result === undefined) return json({ error: "not found" }, 404);
				return json({ ...(result as object), state: onboarding.state });
			} catch (error) {
				return json({ error: message(error) }, error instanceof BadRequest ? 400 : 500);
			}
		},
	});
	return {
		url: `http://127.0.0.1:${server.port}/#${key}`,
		port: server.port ?? port,
		stop: () => server.stop(true),
	};
}

export async function runOnboarding(options: OnboardingOptions): Promise<void> {
	const log = options.log ?? ((line: string) => console.log(line));
	const env = options.env ?? process.env;
	const onboarding = await Onboarding.open(options);
	const server = serveOnboarding(onboarding);
	try {
		log("Continue in your browser. Keep this running until setup finishes, and do not share the link:");
		log("");
		log(`  ${server.url}`);
		log("");
		if (env.SSH_CONNECTION) {
			log("This is a remote host. On your own computer run this first, then open the link there:");
			log(`  ssh -L ${server.port}:127.0.0.1:${server.port} <this host>`);
		} else options.openUrl?.(server.url);
		void onboarding.prepare();
		await onboarding.finished;
		log("Your bot is running. You can close the browser page.");
		// Lets the page read the final state before its server goes away.
		await (options.sleep ?? ((ms: number) => Bun.sleep(ms)))(3_000);
	} finally {
		onboarding.close();
		await server.stop();
	}
}
