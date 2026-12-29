/**
 * Slack setup helpers: a prefilled app manifest so no scope, event, or slash
 * command has to be entered by hand.
 */

const SLACK_APPS_URL = "https://api.slack.com/apps";

/**
 * Every bot scope an ordinary self-hosted app can hold, so the persona can act like
 * any other member. Left out: scopes reserved for partners, Enterprise orgs, or
 * Slack-hosted apps, and those that need an extra app feature this app does not
 * declare. docs/deployment.md documents the same set.
 */
export const SLACK_APP_MANIFEST = {
	display_information: { name: "gajae-way", description: "Your resident gajae-way persona" },
	features: {
		app_home: { home_tab_enabled: false, messages_tab_enabled: true, messages_tab_read_only_enabled: false },
		bot_user: { display_name: "gajae", always_online: true },
		slash_commands: [
			{ command: "/new", description: "Start a new session in this conversation", should_escape: false },
			{ command: "/reset", description: "Reset this conversation's session", should_escape: false },
			{ command: "/restart", description: "Restart the gateway", should_escape: false },
			{ command: "/model", description: "Show or change the model", should_escape: false },
			{ command: "/monitor", description: "Show or change monitors", should_escape: false },
		],
	},
	oauth_config: {
		scopes: {
			bot: [
				"app_mentions:read",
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
				"chat:write.customize",
				"chat:write.public",
				"commands",
				"conversations.connect:read",
				"conversations.connect:write",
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
				"remote_files:read",
				"remote_files:share",
				"remote_files:write",
				"team:read",
				"team.billing:read",
				"team.preferences:read",
				"usergroups:read",
				"usergroups:write",
				"users:read",
				"users:read.email",
				"users:write",
				"users.profile:read",
			],
		},
	},
	settings: {
		event_subscriptions: {
			bot_events: [
				"app_mention",
				"message.channels",
				"message.groups",
				"message.im",
				"message.mpim",
				"reaction_added",
				"reaction_removed",
			],
		},
		interactivity: { is_enabled: true },
		org_deploy_enabled: false,
		socket_mode_enabled: true,
		token_rotation_enabled: false,
	},
} as const;

/** Slack's app-creation page with the manifest already filled in. */
export function slackAppCreationUrl(): string {
	return `${SLACK_APPS_URL}?new_app=1&manifest_json=${encodeURIComponent(JSON.stringify(SLACK_APP_MANIFEST))}`;
}

/** Printed before the two token prompts. */
export function printSlackSetupGuide(log: (line: string) => void): void {
	log("");
	log("Create your Slack app (scopes, events, and commands are prefilled):");
	log("");
	log(`  ${slackAppCreationUrl()}`);
	log("");
	log("1. Pick your workspace, then click 'Next' and 'Create'");
	log("2. Open 'Install App', click 'Install to Workspace', and copy the Bot User OAuth Token (xoxb-…)");
	log("3. Open 'Basic Information' > 'App-Level Tokens', generate a token with the connections:write scope,");
	log("   and copy it (xapp-…)");
	log("4. In Slack, open your own profile > ⋮ > 'Copy member ID'; setup asks for it so the bot accepts your DMs");
	log("");
}
