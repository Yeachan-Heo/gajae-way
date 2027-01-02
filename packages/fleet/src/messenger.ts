import { generateDiscordInviteUrl } from "../../cli/src/discord-setup";
import { buildSlackAppManifest } from "../../cli/src/slack-setup";

export type Fetcher = (input: string, init?: RequestInit) => Promise<Response>;

/** Where a person creates the token that lets this app create Slack apps for them. */
export const SLACK_TOKEN_PAGE = "https://api.slack.com/apps";
/** Never loaded: the app's sign-in window takes the code from this address and closes. */
export const SLACK_REDIRECT = "https://localhost/gajae/slack";

const SLACK_ACCESS = /^xoxe\.xox[bp]-\S+$/;
const SLACK_REFRESH = /^xoxe-\S+$/;

async function slack(
	fetcher: Fetcher,
	method: string,
	params: Record<string, string>,
): Promise<Record<string, unknown>> {
	const { token, ...form } = params;
	const response = await fetcher(`https://slack.com/api/${method}`, {
		method: "POST",
		headers: {
			"content-type": "application/x-www-form-urlencoded",
			...(token ? { authorization: `Bearer ${token}` } : {}),
		},
		body: new URLSearchParams(form).toString(),
	});
	const body = (await response.json()) as Record<string, unknown>;
	// Slack's error is a fixed code; the request, which holds secrets, is never repeated.
	if (body.ok !== true) throw new Error(`Slack ${method}: ${String(body.error ?? `HTTP ${response.status}`)}`);
	return body;
}

function need(source: unknown, key: string): string {
	const value = (source as Record<string, unknown> | undefined)?.[key];
	if (typeof value !== "string" || !value) throw new Error(`Slack returned no ${key}`);
	return value;
}

/**
 * Turns what the person copied into a usable token. Only a refresh token can be
 * kept for the next gajae, and Slack replaces it on every use.
 */
export async function slackSetupToken(
	fetcher: Fetcher,
	copied: string,
): Promise<{ readonly access: string; readonly refresh?: string }> {
	if (SLACK_ACCESS.test(copied)) return { access: copied };
	if (!SLACK_REFRESH.test(copied)) throw new Error("this is not a Slack app configuration token");
	const body = await slack(fetcher, "tooling.tokens.rotate", { refresh_token: copied });
	return { access: need(body, "token"), refresh: need(body, "refresh_token") };
}

export interface SlackApp {
	readonly appId: string;
	readonly clientId: string;
	readonly clientSecret: string;
	readonly appToken: string;
	readonly approveUrl: string;
}

/** Creates a Socket Mode app with every scope already set; only the workspace's approval is left. */
export async function createSlackApp(fetcher: Fetcher, access: string, name: string, state: string): Promise<SlackApp> {
	const manifest = buildSlackAppManifest({ appName: name });
	const body = await slack(fetcher, "apps.manifest.create", {
		token: access,
		manifest: JSON.stringify({
			...manifest,
			oauth_config: { ...manifest.oauth_config, redirect_urls: [SLACK_REDIRECT] },
		}),
		generate_app_token: "true",
	});
	const approve = new URL(need(body, "oauth_authorize_url"));
	// The link is opened for the user, so it may lead only to Slack.
	if (approve.protocol !== "https:" || approve.hostname !== "slack.com")
		throw new Error("Slack returned an unexpected approval link");
	approve.searchParams.set("redirect_uri", SLACK_REDIRECT);
	approve.searchParams.set("state", state);
	return {
		appId: need(body, "app_id"),
		clientId: need(body.credentials, "client_id"),
		clientSecret: need(body.credentials, "client_secret"),
		appToken: need(body, "app_token"),
		approveUrl: approve.href,
	};
}

/** The app ID inside a Socket Mode app-level token (`xapp-1-A123-...`). */
export function slackAppId(appToken: string): string | undefined {
	const parts = appToken.split("-");
	return parts.length >= 4 && /^A[A-Z0-9]+$/.test(parts[2] ?? "") ? parts[2] : undefined;
}

const SLACK_DEAD = /: (?:invalid_auth|not_authed|token_revoked|token_expired|account_inactive)$/;

/**
 * The workspace of an app whose tokens still work and belong together, or undefined when
 * Slack says they never will again. Any other failure is thrown: an outage must not look like a lost app.
 */
export async function slackTeam(fetcher: Fetcher, botToken: string, appToken: string): Promise<string | undefined> {
	try {
		const appId = slackAppId(appToken);
		// The app token names the app; without it there is no way to prove the pair matches.
		if (!appId) return undefined;
		const body = await slack(fetcher, "auth.test", { token: botToken });
		const botId = body.bot_id;
		if (typeof botId !== "string" || !botId) return undefined;
		await slack(fetcher, "apps.connections.open", { token: appToken });
		// auth.test and apps.connections.open validate each token on its own; Slack's bot
		// record is what ties this bot user to the app that owns the app token.
		const info = await slack(fetcher, "bots.info", { token: botToken, bot: botId }).catch((error: Error) => {
			// An app set up by hand may lack users:read; its tokens still work, so it is kept unchecked.
			if (error.message.endsWith(": missing_scope")) return undefined;
			throw error;
		});
		if (info && (info.bot as Record<string, unknown> | undefined)?.app_id !== appId) return undefined;
		return need(body, "team");
	} catch (error) {
		if (SLACK_DEAD.test((error as Error).message)) return undefined;
		throw error;
	}
}

/** Gives the app its picture. Slack wants 512 to 2000 pixels; ours are 512. */
export async function setSlackIcon(
	fetcher: Fetcher,
	access: string,
	appId: string,
	picture: Uint8Array<ArrayBuffer>,
): Promise<void> {
	const form = new FormData();
	form.set("app_id", appId);
	form.set("file", new Blob([picture], { type: "image/jpeg" }), "avatar.jpg");
	const response = await fetcher("https://slack.com/api/apps.icon.set", {
		method: "POST",
		headers: { authorization: `Bearer ${access}` },
		body: form,
	});
	const body = (await response.json()) as { ok?: boolean; error?: string };
	if (body.ok !== true) throw new Error(`Slack apps.icon.set: ${body.error ?? `HTTP ${response.status}`}`);
}

/** Completes the approval. The person who approved becomes the gajae's owner. */
export async function finishSlackApp(
	fetcher: Fetcher,
	app: SlackApp,
	code: string,
): Promise<{ readonly botToken: string; readonly owner: string; readonly team: string }> {
	const body = await slack(fetcher, "oauth.v2.access", {
		client_id: app.clientId,
		client_secret: app.clientSecret,
		code,
		redirect_uri: SLACK_REDIRECT,
	});
	return { botToken: need(body, "access_token"), owner: need(body.authed_user, "id"), team: need(body.team, "name") };
}

/** GATEWAY_MESSAGE_CONTENT_LIMITED: without it the bot receives messages with no text. */
const MESSAGE_CONTENT = 1 << 19;

const ADMINISTRATOR = 1n << 3n;

/** The ways into a conversation with a bot, in the order a newcomer should take them. */
export interface DiscordLinks {
	/** Adds the bot to the person's own account, which is what makes a DM possible without a server. */
	readonly addToAccount: string;
	readonly openChat: string;
	readonly inviteMember: string;
	readonly inviteAdmin: string;
}

export function discordLinks(appId: string): DiscordLinks {
	return {
		addToAccount: `https://discord.com/oauth2/authorize?client_id=${appId}&integration_type=1&scope=applications.commands`,
		openChat: `https://discord.com/users/${appId}`,
		inviteMember: generateDiscordInviteUrl(appId),
		inviteAdmin: generateDiscordInviteUrl(appId, ADMINISTRATOR),
	};
}

/** A bot token begins with the bot's own id, which is public. */
export function discordIdOf(token: string): string {
	const id = Buffer.from(token.split(".")[0] ?? "", "base64").toString("latin1");
	if (!/^\d{15,22}$/.test(id)) throw new Error("this is not a Discord bot token");
	return id;
}

/** Everything a new Discord bot needs after its token exists: its intent, and being addable to an account. */
export async function prepareDiscordBot(
	fetcher: Fetcher,
	token: string,
): Promise<{ readonly name: string; readonly links: DiscordLinks }> {
	if (!/^[\w-]+\.[\w-]+\.[\w-]+$/.test(token)) throw new Error("this is not a Discord bot token");
	const call = async (init: RequestInit = {}) => {
		const response = await fetcher("https://discord.com/api/v10/applications/@me", {
			...init,
			headers: { authorization: `Bot ${token}`, "content-type": "application/json" },
		});
		if (!response.ok) throw new Error(`Discord refused the bot token (HTTP ${response.status})`);
		return (await response.json()) as {
			id: string;
			name: string;
			flags?: number;
			integration_types_config?: Record<string, object>;
		};
	};
	const app = await call();
	const flags = app.flags ?? 0;
	const contexts = app.integration_types_config ?? { "0": {} };
	const changes = {
		...(flags & MESSAGE_CONTENT ? {} : { flags: flags | MESSAGE_CONTENT }),
		...(contexts["1"]
			? {}
			: {
					integration_types_config: {
						...contexts,
						"1": { oauth2_install_params: { scopes: ["applications.commands"], permissions: "0" } },
					},
				}),
	};
	if (Object.keys(changes).length > 0) await call({ method: "PATCH", body: JSON.stringify(changes) });
	return { name: app.name, links: discordLinks(app.id) };
}
