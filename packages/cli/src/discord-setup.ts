/**
 * Discord setup helpers: guided bot token acquisition and invite URL generation.
 */

const DEVELOPER_PORTAL_URL = "https://discord.com/developers/applications";

/**
 * Discord OAuth2 scopes needed for the adapter.
 * `bot` allows the bot to join servers.
 * `applications.commands` allows slash commands (future feature).
 */
export const DISCORD_BOT_SCOPES = ["bot", "applications.commands"];

/**
 * Default bot permissions: what an active human member can do in a server, plus
 * managing channels and messages. ADMINISTRATOR, managing the server, roles,
 * or webhooks, moderating members (kick, ban, timeout), and MANAGE_THREADS
 * (moderator-wide access to private threads) are left out.
 * Bits: https://docs.discord.com/developers/topics/permissions
 */
const DISCORD_PERMISSION_BITS = {
	CREATE_INSTANT_INVITE: 1n << 0n,
	MANAGE_CHANNELS: 1n << 4n,
	ADD_REACTIONS: 1n << 6n,
	STREAM: 1n << 9n,
	VIEW_CHANNEL: 1n << 10n,
	SEND_MESSAGES: 1n << 11n,
	SEND_TTS_MESSAGES: 1n << 12n,
	MANAGE_MESSAGES: 1n << 13n,
	EMBED_LINKS: 1n << 14n,
	ATTACH_FILES: 1n << 15n,
	READ_MESSAGE_HISTORY: 1n << 16n,
	MENTION_EVERYONE: 1n << 17n,
	USE_EXTERNAL_EMOJIS: 1n << 18n,
	CONNECT: 1n << 20n,
	SPEAK: 1n << 21n,
	USE_VAD: 1n << 25n,
	CHANGE_NICKNAME: 1n << 26n,
	USE_APPLICATION_COMMANDS: 1n << 31n,
	REQUEST_TO_SPEAK: 1n << 32n,
	CREATE_PUBLIC_THREADS: 1n << 35n,
	CREATE_PRIVATE_THREADS: 1n << 36n,
	USE_EXTERNAL_STICKERS: 1n << 37n,
	SEND_MESSAGES_IN_THREADS: 1n << 38n,
	USE_EMBEDDED_ACTIVITIES: 1n << 39n,
	USE_SOUNDBOARD: 1n << 42n,
	CREATE_GUILD_EXPRESSIONS: 1n << 43n,
	CREATE_EVENTS: 1n << 44n,
	USE_EXTERNAL_SOUNDS: 1n << 45n,
	SEND_VOICE_MESSAGES: 1n << 46n,
	SET_VOICE_CHANNEL_STATUS: 1n << 48n,
	SEND_POLLS: 1n << 49n,
	USE_EXTERNAL_APPS: 1n << 50n,
	PIN_MESSAGES: 1n << 51n,
	BYPASS_SLOWMODE: 1n << 52n,
} as const;

export const DISCORD_BOT_PERMISSIONS = Object.values(DISCORD_PERMISSION_BITS).reduce(
	(all, permission) => all | permission,
	0n,
);

/**
 * Prints step-by-step guidance for getting a Discord bot token.
 * Called before asking the user to paste the token.
 */
export function printDiscordSetupGuide(log: (line: string) => void): void {
	log("");
	log("═══════════════════════════════════════════════════════════════════════════════════");
	log("  Getting your Discord bot token");
	log("═══════════════════════════════════════════════════════════════════════════════════");
	log("");
	log("1. Open the Discord Developer Portal:");
	log(`   ${DEVELOPER_PORTAL_URL}`);
	log("");
	log("2. Click 'New Application' and choose a name (e.g., 'My gajae-way agent')");
	log("");
	log("3. In the left menu, click 'Bot' → 'Add Bot'");
	log("");
	log("4. Under 'TOKEN', click 'Reset Token' → 'Yes, do it!'");
	log("");
	log("5. Click 'Copy' to copy your bot token (it starts with 'MTI...')");
	log("");
	log("6. (Important) Scroll down to 'GATEWAY INTENTS' and enable 'MESSAGE CONTENT INTENT'");
	log("   This allows the bot to read message text, not just usernames.");
	log("");
	log("7. Click 'Save Changes'");
	log("");
	log("8. Come back here and paste your token below");
	log("");
	log("═══════════════════════════════════════════════════════════════════════════════════");
	log("");
}

/**
 * Generates an OAuth2 invite URL for the Discord bot.
 * The URL allows server owners to authorize the bot with the required permissions.
 *
 * @param appId - The Discord application ID (obtained from the API)
 * @returns A clickable invite URL
 */
export function generateDiscordInviteUrl(appId: string, permissions: bigint = DISCORD_BOT_PERMISSIONS): string {
	const scopeParam = DISCORD_BOT_SCOPES.join("+");
	const permissionsParam = String(permissions);
	return `https://discord.com/oauth2/authorize?client_id=${appId}&scope=${scopeParam}&permissions=${permissionsParam}`;
}

/**
 * Formats the Discord bot setup success message with the invite URL.
 * Includes clear instructions for the user to authorize the bot in their server.
 */
export function printDiscordBotReady(log: (line: string) => void, appId: string, botName?: string): void {
	const inviteUrl = generateDiscordInviteUrl(appId);

	log("");
	log("═══════════════════════════════════════════════════════════════════════════════════");
	log("  ✓ Discord bot token validated");
	log("═══════════════════════════════════════════════════════════════════════════════════");
	log("");
	log(`Application ID: ${appId}`);
	if (botName) {
		log(`Bot name: ${botName}`);
	}
	log("");
	log("To invite your bot to your Discord server, click this link:");
	log("");
	log(`  ${inviteUrl}`);
	log("");
	log("Then:");
	log("  1. Choose the server where you want to add the bot");
	log("  2. Click 'Authorize'");
	log("  3. Complete the CAPTCHA");
	log("");
	log("Once authorized, send the bot a DM and start chatting!");
	log("");
	log("═══════════════════════════════════════════════════════════════════════════════════");
	log("");
}
