import { describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DEFAULT_SLACK_SCOPES } from "../../relay/src/server";
import { browserOpenCommand, isSafeBrowserUrl } from "../src/browser";
import { type Prompter, parseSetupArgs, runSetup, SetupError } from "../src/setup";
import {
	buildSlackAppManifest,
	generateSlackManifestUrl,
	printSlackSetupGuide,
	SLACK_BOT_EVENTS,
	SLACK_BOT_SCOPES,
	SLACK_SLASH_COMMANDS,
} from "../src/slack-setup";

describe("browser opener helpers", () => {
	test("permits only https and loopback http URLs", () => {
		expect(isSafeBrowserUrl("https://api.slack.com/apps?new_app=1")).toBe(true);
		expect(isSafeBrowserUrl("http://127.0.0.1:8787/oauth")).toBe(true);
		expect(isSafeBrowserUrl("http://localhost:8787/oauth")).toBe(true);
		expect(isSafeBrowserUrl("http://example.com/oauth")).toBe(false);
		expect(isSafeBrowserUrl("file:///etc/passwd")).toBe(false);
		expect(isSafeBrowserUrl("javascript:alert(1)")).toBe(false);
	});

	test("builds platform-appropriate open commands without invoking cmd.exe on Windows", () => {
		expect(browserOpenCommand("https://api.slack.com/apps", "darwin")).toEqual(["open", "https://api.slack.com/apps"]);
		expect(browserOpenCommand("https://api.slack.com/apps", "linux")).toEqual([
			"xdg-open",
			"https://api.slack.com/apps",
		]);
		const queryUrl = "https://api.slack.com/apps?new_app=1&manifest_json=abc&calc=1";
		expect(browserOpenCommand(queryUrl, "win32")).toEqual(["rundll32.exe", "url.dll,FileProtocolHandler", queryUrl]);
		expect(browserOpenCommand("file:///tmp/x", "darwin")).toBeUndefined();
	});

	test("passes raw ampersands in HTTPS URLs to the Windows native URI handler", () => {
		const malicious = "https://relay.example.com/oauth?code=abc&notepad=1&calc=1";
		expect(isSafeBrowserUrl(malicious)).toBe(true);
		const command = browserOpenCommand(malicious, "win32");
		expect(command).toEqual(["rundll32.exe", "url.dll,FileProtocolHandler", malicious]);
		expect(command).not.toContain("cmd");
		expect(command).not.toContain("/c");
	});
});

describe("Slack 1-click app manifest", () => {
	test("builds canonical Socket Mode manifest with every required scope, event, and command", () => {
		const manifest = buildSlackAppManifest({ appName: "My Team Gajae" });
		expect(manifest.display_information.name).toBe("My Team Gajae");
		expect(manifest.features.bot_user.display_name).toBe("My Team Gajae");
		expect(manifest.features.bot_user.always_online).toBe(true);
		expect(manifest.settings.socket_mode_enabled).toBe(true);
		expect(manifest.settings.interactivity.is_enabled).toBe(true);
		expect(manifest.settings.event_subscriptions.request_url).toBeUndefined();
		expect(manifest.oauth_config.scopes.bot).toEqual([...SLACK_BOT_SCOPES]);
		expect(manifest.oauth_config.scopes.bot).toContain("channels:join");
		expect(manifest.oauth_config.scopes.bot.filter((scope) => scope.startsWith("admin"))).toEqual([]);
		expect([...DEFAULT_SLACK_SCOPES] as string[]).toEqual([...SLACK_BOT_SCOPES]);
		expect(manifest.settings.event_subscriptions.bot_events).toEqual([...SLACK_BOT_EVENTS]);
		expect(manifest.features.slash_commands.map((c) => c.command)).toEqual(SLACK_SLASH_COMMANDS.map((c) => c.command));
	});

	test("rejects non-loopback plaintext http relayBaseUrl and allows loopback http", () => {
		expect(() => buildSlackAppManifest({ relayBaseUrl: "http://relay.example.com" })).toThrow(/https:\/\//);
		expect(() => generateSlackManifestUrl({ relayBaseUrl: "http://192.168.1.5:8787" })).toThrow(/https:\/\//);

		const manifest = buildSlackAppManifest({ relayBaseUrl: "http://127.0.0.1:8787/" });
		expect(manifest.settings.socket_mode_enabled).toBe(false);
		expect(manifest.oauth_config.redirect_urls).toEqual(["http://127.0.0.1:8787/v1/oauth/slack/callback"]);
		expect(manifest.settings.event_subscriptions.request_url).toBe("http://127.0.0.1:8787/v1/webhooks/slack/events");
		expect(manifest.settings.interactivity.request_url).toBe("http://127.0.0.1:8787/v1/webhooks/slack/interactive");
		for (const cmd of manifest.features.slash_commands) {
			expect(cmd.url).toBe("http://127.0.0.1:8787/v1/webhooks/slack/commands");
		}

		const localhostManifest = buildSlackAppManifest({ relayBaseUrl: "http://localhost:8787" });
		expect(localhostManifest.oauth_config.redirect_urls).toEqual(["http://localhost:8787/v1/oauth/slack/callback"]);
		const ipv6Manifest = buildSlackAppManifest({ relayBaseUrl: "http://[::1]:8787" });
		expect(ipv6Manifest.oauth_config.redirect_urls).toEqual(["http://[::1]:8787/v1/oauth/slack/callback"]);
	});

	test("builds hosted relay HTTP manifest when relayBaseUrl is provided", () => {
		const manifest = buildSlackAppManifest({ relayBaseUrl: "https://relay.gajaeway.dev/" });
		expect(manifest.settings.socket_mode_enabled).toBe(false);
		expect(manifest.oauth_config.redirect_urls).toEqual(["https://relay.gajaeway.dev/v1/oauth/slack/callback"]);
		expect(manifest.settings.event_subscriptions.request_url).toBe(
			"https://relay.gajaeway.dev/v1/webhooks/slack/events",
		);
		expect(manifest.settings.interactivity.request_url).toBe(
			"https://relay.gajaeway.dev/v1/webhooks/slack/interactive",
		);
		for (const cmd of manifest.features.slash_commands) {
			expect(cmd.url).toBe("https://relay.gajaeway.dev/v1/webhooks/slack/commands");
		}
	});

	test("encodes a round-trippable Slack 1-click manifest URL", () => {
		const url = generateSlackManifestUrl({ appName: "gajae-employee" });
		const parsed = new URL(url);
		expect(parsed.origin).toBe("https://api.slack.com");
		expect(parsed.pathname).toBe("/apps");
		expect(parsed.searchParams.get("new_app")).toBe("1");
		const rawJson = parsed.searchParams.get("manifest_json");
		expect(rawJson).toBeTruthy();
		const decoded = JSON.parse(rawJson as string);
		expect(decoded.display_information.name).toBe("gajae-employee");
		expect(decoded.settings.socket_mode_enabled).toBe(true);
	});

	test("prints concise 3-step guide including the 1-click URL", () => {
		const lines: string[] = [];
		const url = printSlackSetupGuide((line) => lines.push(line));
		const output = lines.join("\n");
		expect(output).toContain(url);
		expect(output).toContain("connections:write");
		expect(output).toContain("xoxb-");
		expect(output).toContain("xapp-");
	});

	test("branches the setup guide for hosted relay mode and omits Socket Mode / app-token steps", () => {
		const lines: string[] = [];
		const url = printSlackSetupGuide((line) => lines.push(line), { relayBaseUrl: "https://relay.example.com/" });
		const output = lines.join("\n");
		expect(output).toContain(url);
		expect(output).toContain("1-Click Slack App Setup (Hosted OAuth Relay");
		expect(output).toContain("gajaeway connect slack --relay-url https://relay.example.com");
		expect(output).not.toContain("1-Click Slack App Setup (Socket Mode");
		expect(output).not.toContain("connections:write");
		expect(output).not.toContain("xapp-");
		expect(output).not.toContain("xoxb-");
	});
});

describe("gajaeway setup --slack-manifest and interactive guide", () => {
	test("parses standalone --slack-manifest flags and rejects incompatible combinations", () => {
		expect(parseSetupArgs(["--slack-manifest", "--name", "Acme Bot", "--json"])).toMatchObject({
			mode: "slack-manifest",
			appName: "Acme Bot",
			json: true,
		});
		expect(() => parseSetupArgs(["--slack-manifest", "--from-env"])).toThrow(SetupError);
		expect(() => parseSetupArgs(["--json"])).toThrow(SetupError);
		expect(() => parseSetupArgs(["--status", "--slack-manifest"])).toThrow(SetupError);
	});

	test("outputs raw manifest JSON with --slack-manifest --json", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-slack-manifest-"));
		try {
			const lines: string[] = [];
			await runSetup(["--slack-manifest", "--name", "Team Employee", "--json"], {
				home,
				log: (line) => lines.push(line),
			});
			const parsed = JSON.parse(lines.join("\n"));
			expect(parsed.display_information.name).toBe("Team Employee");
			expect(parsed.settings.socket_mode_enabled).toBe(true);
		} finally {
			await rm(home, { recursive: true, force: true });
		}
	});

	test("opens the 1-click Slack manifest URL when --open is passed", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-slack-open-"));
		try {
			const opened: string[] = [];
			const lines: string[] = [];
			await runSetup(["--slack-manifest", "--open"], {
				home,
				log: (line) => lines.push(line),
				openUrl: async (url) => {
					opened.push(url);
					return true;
				},
			});
			expect(opened).toHaveLength(1);
			expect(opened[0]).toStartWith("https://api.slack.com/apps?new_app=1&manifest_json=");
		} finally {
			await rm(home, { recursive: true, force: true });
		}
	});

	test("prints hosted relay guide for --slack-manifest --relay-url", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-slack-relay-guide-"));
		try {
			const lines: string[] = [];
			await runSetup(["--slack-manifest", "--relay-url", "https://relay.example.com"], {
				home,
				log: (line) => lines.push(line),
			});
			const output = lines.join("\n");
			expect(output).toContain("gajaeway connect slack --relay-url https://relay.example.com");
			expect(output).not.toContain("connections:write");
			expect(output).not.toContain("xapp-");
			expect(output).not.toContain("xoxb-");
		} finally {
			await rm(home, { recursive: true, force: true });
		}
	});

	test("prints Slack 1-click manifest guide during interactive setup without changing prompt flow", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-slack-interactive-"));
		try {
			const lines: string[] = [];
			const opened: string[] = [];
			const secrets = ["xoxb-1111-2222-slack-bot-secret", "xapp-1-A111-3333-slack-app-secret"];
			const answers = ["U12345"];
			const prompter: Prompter = {
				ask: async () => answers.shift() ?? "",
				askSecret: async () => secrets.shift() ?? "",
				close: () => {},
			};
			await runSetup(["--adapters", "slack", "--open"], {
				home,
				log: (line) => lines.push(line),
				prompter: () => prompter,
				openUrl: async (url) => {
					opened.push(url);
					return true;
				},
				fetch: async (url) => {
					if (url === "https://slack.com/api/auth.test")
						return new Response(JSON.stringify({ ok: true, user: "gajae", user_id: "U1", team: "T1", bot_id: "B1" }));
					if (url === "https://slack.com/api/apps.connections.open")
						return new Response(JSON.stringify({ ok: true, url: "wss://example.invalid/socket" }));
					throw new Error(`unexpected url ${url}`);
				},
			});
			expect(lines.join("\n")).toContain("https://api.slack.com/apps?new_app=1&manifest_json=");
			expect(opened).toHaveLength(1);
			expect(opened[0]).toStartWith("https://api.slack.com/apps?new_app=1&manifest_json=");
		} finally {
			await rm(home, { recursive: true, force: true });
		}
	});
});
