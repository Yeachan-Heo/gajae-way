import { describe, expect, test } from "bun:test";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { SLACK_APP_MANIFEST, slackAppCreationUrl } from "../src/slack-setup";

describe("Slack app manifest", () => {
	test("the creation URL carries the manifest intact", () => {
		const url = new URL(slackAppCreationUrl());
		expect(url.origin + url.pathname).toBe("https://api.slack.com/apps");
		expect(url.searchParams.get("new_app")).toBe("1");
		expect(JSON.parse(url.searchParams.get("manifest_json") ?? "")).toEqual(SLACK_APP_MANIFEST);
	});

	test("scopes and events match the documented adapter requirements", async () => {
		const doc = await readFile(join(import.meta.dir, "../../../docs/deployment.md"), "utf8");
		const scopes = doc.match(/Bot token scopes: `([^`]+)`/)?.[1]?.split(" ") ?? [];
		const events = doc.match(/Event subscriptions \(bot events\): `([^`]+)`/)?.[1]?.split(" ") ?? [];
		expect([...SLACK_APP_MANIFEST.oauth_config.scopes.bot].sort() as string[]).toEqual(scopes.sort());
		expect([...SLACK_APP_MANIFEST.settings.event_subscriptions.bot_events].sort() as string[]).toEqual(events.sort());
	});
});
