import { type RelayServerConfig, startRelayServer } from "./server";

function envOrUndefined(name: string): string | undefined {
	const value = process.env[name]?.trim();
	return value && value.length > 0 ? value : undefined;
}

export function relayConfigFromEnv(): RelayServerConfig {
	const slackClientId = envOrUndefined("GAJAEWAY_RELAY_SLACK_CLIENT_ID");
	const slackClientSecret = envOrUndefined("GAJAEWAY_RELAY_SLACK_CLIENT_SECRET");
	const slackSigningSecret = envOrUndefined("GAJAEWAY_RELAY_SLACK_SIGNING_SECRET");
	const slack =
		slackClientId && slackClientSecret && slackSigningSecret
			? { clientId: slackClientId, clientSecret: slackClientSecret, signingSecret: slackSigningSecret }
			: undefined;

	const discordClientId = envOrUndefined("GAJAEWAY_RELAY_DISCORD_CLIENT_ID");
	const discordClientSecret = envOrUndefined("GAJAEWAY_RELAY_DISCORD_CLIENT_SECRET");
	const discord =
		discordClientId && discordClientSecret
			? { clientId: discordClientId, clientSecret: discordClientSecret }
			: undefined;

	const portRaw = envOrUndefined("PORT") ?? envOrUndefined("GAJAEWAY_RELAY_PORT") ?? "8787";
	const port = Number.parseInt(portRaw, 10);
	if (!Number.isInteger(port) || port < 0 || port > 65535) {
		throw new Error(`Invalid relay port: ${portRaw}`);
	}

	return {
		hostname: envOrUndefined("GAJAEWAY_RELAY_HOST") ?? "0.0.0.0",
		port,
		publicBaseUrl: envOrUndefined("GAJAEWAY_RELAY_PUBLIC_URL"),
		...(slack ? { slack } : {}),
		...(discord ? { discord } : {}),
	};
}

if (import.meta.main) {
	const running = startRelayServer(relayConfigFromEnv());
	console.log(`gajae-way relay listening on ${running.baseUrl}`);
	const stop = () => {
		running.stop();
		process.exit(0);
	};
	process.once("SIGINT", stop);
	process.once("SIGTERM", stop);
}
