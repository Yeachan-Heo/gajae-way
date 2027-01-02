/**
 * Slack setup helpers: 1-click App Manifest URL generation and guided setup.
 *
 * Slack's `https://api.slack.com/apps?new_app=1&manifest_json=...` endpoint
 * pre-populates every OAuth scope, Socket Mode toggle, interactivity flag,
 * event subscription, and slash command so operators avoid clicking through
 * 15+ console screens.
 */

import { isSafeBrowserUrl } from "./browser";

export const SLACK_MANIFEST_CREATE_URL = "https://api.slack.com/apps";

/**
 * Default bot token scopes: what a human teammate can do in the workspace, such as
 * joining and creating channels, inviting people, pinning, and editing canvases.
 * Workspace administration, app management, and Slack Connect scopes are left out.
 * Keep in sync with the relay's DEFAULT_SLACK_SCOPES and docs/deployment.md.
 */
export const SLACK_BOT_SCOPES = [
	"app_mentions:read",
	"assistant:write",
	"bookmarks:read",
	"bookmarks:write",
	"calls:read",
	"calls:write",
	"canvases:read",
	"canvases:write",
	"channels:history",
	"channels:join",
	"channels:manage",
	"channels:read",
	"channels:write.invites",
	"channels:write.topic",
	"chat:write",
	"chat:write.public",
	"commands",
	"dnd:read",
	"emoji:read",
	"files:read",
	"files:write",
	"groups:history",
	"groups:read",
	"groups:write",
	"groups:write.invites",
	"groups:write.topic",
	"im:history",
	"im:read",
	"im:write",
	"im:write.topic",
	"lists:read",
	"lists:write",
	"mpim:history",
	"mpim:read",
	"mpim:write",
	"mpim:write.topic",
	"pins:read",
	"pins:write",
	"reactions:read",
	"reactions:write",
	"reminders:read",
	"reminders:write",
	"search:read.files",
	"search:read.public",
	"search:read.users",
	"team:read",
	"usergroups:read",
	"usergroups:write",
	"users.profile:read",
	"users:read",
	"users:read.email",
	"users:write",
] as const;

/** Canonical Event Subscriptions (bot events) delivered to `gajaeway-slack`. */
export const SLACK_BOT_EVENTS = [
	"app_mention",
	"message.channels",
	"message.groups",
	"message.im",
	"message.mpim",
	"reaction_added",
	"reaction_removed",
] as const;

export interface SlackManifestSlashCommand {
	readonly command: string;
	readonly description: string;
	readonly usage_hint?: string;
	readonly should_escape: boolean;
	readonly url?: string;
}

export const SLACK_SLASH_COMMANDS: readonly Omit<SlackManifestSlashCommand, "url">[] = [
	{
		command: "/new",
		description: "Start a fresh session in this room",
		should_escape: false,
	},
	{
		command: "/reset",
		description: "Reset the current conversation session",
		should_escape: false,
	},
	{
		command: "/stop",
		description: "Stop the running turn and keep the session",
		should_escape: false,
	},
	{
		command: "/restart",
		description: "Restart the gajae-way gateway (owner only)",
		should_escape: false,
	},
	{
		command: "/model",
		description: "Inspect or switch the model for this room",
		usage_hint: "[model-id|clear]",
		should_escape: false,
	},
	{
		command: "/monitor",
		description: "Inspect or update monitor configuration (owner only)",
		usage_hint: "model <name> [model|default]",
		should_escape: false,
	},
] as const;

export interface SlackManifestOptions {
	/** App name shown in Slack App directory and OAuth screens (max 35 chars). */
	readonly appName?: string;
	/** Bot display name shown in channels (max 35 chars). */
	readonly displayName?: string;
	/** Short app description shown in Slack App settings. */
	readonly description?: string;
	/**
	 * When set, generates an HTTP Events API + OAuth manifest targeting a hosted
	 * gajae-way relay base URL (e.g. `https://relay.gajaeway.dev`) instead of
	 * self-hosted Socket Mode.
	 */
	readonly relayBaseUrl?: string;
}

export interface SlackAppManifest {
	readonly display_information: {
		readonly name: string;
		readonly description: string;
		readonly background_color: string;
	};
	readonly features: {
		readonly app_home: {
			readonly home_tab_enabled: boolean;
			readonly messages_tab_enabled: boolean;
			readonly messages_tab_read_only_enabled: boolean;
		};
		readonly bot_user: {
			readonly display_name: string;
			readonly always_online: boolean;
		};
		readonly slash_commands: readonly SlackManifestSlashCommand[];
	};
	readonly oauth_config: {
		readonly redirect_urls?: readonly string[];
		readonly scopes: {
			readonly bot: readonly string[];
		};
	};
	readonly settings: {
		readonly event_subscriptions: {
			readonly request_url?: string;
			readonly bot_events: readonly string[];
		};
		readonly interactivity: {
			readonly is_enabled: boolean;
			readonly request_url?: string;
		};
		readonly org_deploy_enabled: boolean;
		readonly socket_mode_enabled: boolean;
		readonly token_rotation_enabled: boolean;
	};
}

function trimName(value: string | undefined, fallback: string): string {
	const cleaned = (value ?? "").trim().replace(/\s+/g, " ");
	return (cleaned || fallback).slice(0, 35);
}

function normalizeBaseUrl(raw: string): string {
	const trimmed = raw.trim().replace(/\/+$/, "");
	if (!isSafeBrowserUrl(trimmed)) {
		throw new Error(`relayBaseUrl must use https:// (plaintext http:// is permitted only for loopback hosts): ${raw}`);
	}
	return trimmed;
}

/**
 * Builds the canonical Slack App Manifest for either self-hosted Socket Mode
 * (default) or a hosted gajae-way OAuth relay (`relayBaseUrl`).
 */
export function buildSlackAppManifest(options: SlackManifestOptions = {}): SlackAppManifest {
	const appName = trimName(options.appName, "gajae-way");
	const displayName = trimName(options.displayName ?? options.appName, appName);
	const description =
		options.description?.trim() || "Work-first coding teammate powered by gajae-way (Agent to Employee).";
	const relayBase = options.relayBaseUrl ? normalizeBaseUrl(options.relayBaseUrl) : undefined;

	const slashCommands: SlackManifestSlashCommand[] = SLACK_SLASH_COMMANDS.map((cmd) => ({
		...cmd,
		...(relayBase ? { url: `${relayBase}/v1/webhooks/slack/commands` } : {}),
	}));

	return {
		display_information: {
			name: appName,
			description,
			background_color: "#1B1F2A",
		},
		features: {
			app_home: {
				home_tab_enabled: false,
				messages_tab_enabled: true,
				messages_tab_read_only_enabled: false,
			},
			bot_user: {
				display_name: displayName,
				always_online: true,
			},
			slash_commands: slashCommands,
		},
		oauth_config: {
			...(relayBase ? { redirect_urls: [`${relayBase}/v1/oauth/slack/callback`] } : {}),
			scopes: {
				bot: [...SLACK_BOT_SCOPES],
			},
		},
		settings: {
			event_subscriptions: {
				...(relayBase ? { request_url: `${relayBase}/v1/webhooks/slack/events` } : {}),
				bot_events: [...SLACK_BOT_EVENTS],
			},
			interactivity: {
				is_enabled: true,
				...(relayBase ? { request_url: `${relayBase}/v1/webhooks/slack/interactive` } : {}),
			},
			org_deploy_enabled: false,
			socket_mode_enabled: relayBase === undefined,
			token_rotation_enabled: false,
		},
	};
}

/**
 * Returns Slack's official 1-click app-creation URL pre-filled with the
 * complete gajae-way manifest JSON.
 */
export function generateSlackManifestUrl(options: SlackManifestOptions = {}): string {
	const manifest = buildSlackAppManifest(options);
	const encoded = encodeURIComponent(JSON.stringify(manifest));
	return `${SLACK_MANIFEST_CREATE_URL}?new_app=1&manifest_json=${encoded}`;
}

/**
 * Prints concise 3-step Slack setup guidance powered by the 1-click App
 * Manifest URL. Branches between hosted relay (HTTP Events API + OAuth) and
 * self-hosted Socket Mode instructions.
 */
export function printSlackSetupGuide(log: (line: string) => void, options: SlackManifestOptions = {}): string {
	const url = generateSlackManifestUrl(options);
	const relayBase = options.relayBaseUrl ? normalizeBaseUrl(options.relayBaseUrl) : undefined;
	log("");
	log("═══════════════════════════════════════════════════════════════════════════════════");
	if (relayBase) {
		log("  1-Click Slack App Setup (Hosted OAuth Relay — HTTP Events API & OAuth pre-filled)");
	} else {
		log("  1-Click Slack App Setup (Socket Mode — all scopes & events pre-filled)");
	}
	log("═══════════════════════════════════════════════════════════════════════════════════");
	log("");
	log("1. Open this pre-filled Slack App Manifest link:");
	log(`   ${url}`);
	log("");
	log("2. Pick your workspace → click 'Next' → click 'Create'");
	log("");
	if (relayBase) {
		log("3. Connect the workspace through the relay (no Socket Mode or app token needed):");
		log(`   gajaeway connect slack --relay-url ${relayBase}`);
		log("   Complete Slack OAuth in your browser; the relay stores the workspace credentials for the CLI.");
		log("");
		log("This manifest disables Socket Mode and configures HTTP Events API, interactivity, slash-command,");
		log("and OAuth callback URLs on the relay.");
	} else {
		log("3. Copy your two tokens:");
		log("   • Bot Token (xoxb-…):  Install App → 'Install to Workspace' → Copy Bot User OAuth Token");
		log("   • App Token (xapp-…):  Basic Information → 'App-Level Tokens' → Generate Token");
		log("                          with scope 'connections:write' → Copy");
		log("");
		log("Tip: Want zero-portal OAuth login? Use `gajaeway connect slack` with a relay.");
	}
	log("");
	log("═══════════════════════════════════════════════════════════════════════════════════");
	log("");
	return url;
}
