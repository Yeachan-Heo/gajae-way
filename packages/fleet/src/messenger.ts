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

/** Everything a new Discord bot needs after its token exists: its intent and its invite link. */
export async function prepareDiscordBot(
	fetcher: Fetcher,
	token: string,
): Promise<{ readonly name: string; readonly inviteUrl: string }> {
	if (!/^[\w-]+\.[\w-]+\.[\w-]+$/.test(token)) throw new Error("this is not a Discord bot token");
	const call = async (init: RequestInit = {}) => {
		const response = await fetcher("https://discord.com/api/v10/applications/@me", {
			...init,
			headers: { authorization: `Bot ${token}`, "content-type": "application/json" },
		});
		if (!response.ok) throw new Error(`Discord refused the bot token (HTTP ${response.status})`);
		return (await response.json()) as { id: string; name: string; flags?: number };
	};
	const app = await call();
	const flags = app.flags ?? 0;
	if (!(flags & MESSAGE_CONTENT))
		await call({ method: "PATCH", body: JSON.stringify({ flags: flags | MESSAGE_CONTENT }) });
	return { name: app.name, inviteUrl: generateDiscordInviteUrl(app.id) };
}
