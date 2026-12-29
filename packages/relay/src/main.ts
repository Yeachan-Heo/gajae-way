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

	const tokenSecret = envOrUndefined("GAJAEWAY_RELAY_TOKEN_SECRET");
	if (!tokenSecret) {
		throw new Error(
			"GAJAEWAY_RELAY_TOKEN_SECRET is required: set a dedicated relay token signing secret independent from the Slack signing secret.",
		);
	}
	if (slackSigningSecret && tokenSecret === slackSigningSecret) {
		throw new Error(
			"GAJAEWAY_RELAY_TOKEN_SECRET must be different from GAJAEWAY_RELAY_SLACK_SIGNING_SECRET: a signing-secret leak must not permit relay-token forgery.",
		);
	}

	const portRaw = envOrUndefined("PORT") ?? envOrUndefined("GAJAEWAY_RELAY_PORT") ?? "8787";
	const port = Number.parseInt(portRaw, 10);
	if (!Number.isInteger(port) || port < 0 || port > 65535) {
		throw new Error(`Invalid relay port: ${portRaw}`);
	}

	const publicBaseUrl = envOrUndefined("GAJAEWAY_RELAY_PUBLIC_URL");
	const clientIpHeader = envOrUndefined("GAJAEWAY_RELAY_CLIENT_IP_HEADER")?.toLowerCase();
	if (clientIpHeader !== undefined && !/^[a-z0-9-]+$/.test(clientIpHeader)) {
		throw new Error("GAJAEWAY_RELAY_CLIENT_IP_HEADER must be an HTTP header name.");
	}
	// The relay does not terminate TLS, so an https:// public URL means a proxy is in front
	// and every client would otherwise share the proxy's address and its pairing limit.
	if (publicBaseUrl?.toLowerCase().startsWith("https://") && !clientIpHeader) {
		throw new Error(
			"GAJAEWAY_RELAY_CLIENT_IP_HEADER is required with an https:// GAJAEWAY_RELAY_PUBLIC_URL: name the header in which your proxy reports the client address (for example x-forwarded-for).",
		);
	}

	return {
		hostname: envOrUndefined("GAJAEWAY_RELAY_HOST") ?? "0.0.0.0",
		port,
		publicBaseUrl,
		clientIpHeader,
		tokenSecret,
		...(slack ? { slack } : {}),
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
