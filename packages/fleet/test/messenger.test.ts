import { expect, test } from "bun:test";
import {
	createSlackApp,
	type Fetcher,
	finishSlackApp,
	prepareDiscordBot,
	SLACK_REDIRECT,
	slackSetupToken,
} from "../src/messenger";

function recorder(...replies: object[]) {
	const calls: { url: string; init: RequestInit }[] = [];
	const fetcher: Fetcher = async (url, init = {}) => {
		calls.push({ url, init });
		return Response.json(replies[calls.length - 1] ?? {});
	};
	return { calls, fetcher };
}

const CREATED = {
	ok: true,
	app_id: "A1",
	app_token: "xapp-1",
	credentials: { client_id: "1.2", client_secret: "shh" },
	oauth_authorize_url: "https://slack.com/oauth/v2/authorize?client_id=1.2&scope=chat:write",
};

test("a refresh token is exchanged and its replacement is returned", async () => {
	const { fetcher } = recorder({ ok: true, token: "xoxe.xoxp-new", refresh_token: "xoxe-next" });
	expect(await slackSetupToken(fetcher, "xoxe-old")).toEqual({ access: "xoxe.xoxp-new", refresh: "xoxe-next" });
	expect(await slackSetupToken(fetcher, "xoxe.xoxp-direct")).toEqual({ access: "xoxe.xoxp-direct" });
	await expect(slackSetupToken(fetcher, "xoxb-bot")).rejects.toThrow("not a Slack app configuration token");
});

test("a Slack app is created in Socket Mode and its approval returns to this app", async () => {
	const { calls, fetcher } = recorder(CREATED);
	const app = await createSlackApp(fetcher, "xoxe.xoxp-a", "red", "state-1");
	const form = new URLSearchParams(String(calls[0]?.init.body));
	const manifest = JSON.parse(form.get("manifest") ?? "");
	expect(manifest.display_information.name).toBe("red");
	expect(manifest.settings.socket_mode_enabled).toBe(true);
	expect(manifest.oauth_config.redirect_urls).toEqual([SLACK_REDIRECT]);
	expect(form.get("generate_app_token")).toBe("true");
	const approve = new URL(app.approveUrl);
	expect(approve.searchParams.get("state")).toBe("state-1");
	expect(approve.searchParams.get("redirect_uri")).toBe(SLACK_REDIRECT);
});

test("an approval link that leaves Slack is refused", async () => {
	const { fetcher } = recorder({ ...CREATED, oauth_authorize_url: "https://slack.com.evil.test/x" });
	await expect(createSlackApp(fetcher, "xoxe.xoxp-a", "red", "s")).rejects.toThrow("unexpected approval link");
});

test("the approver becomes the owner, and a Slack error never repeats a secret", async () => {
	const app = await createSlackApp(recorder(CREATED).fetcher, "xoxe.xoxp-a", "red", "s");
	const done = recorder({ ok: true, access_token: "xoxb-1", authed_user: { id: "U1" }, team: { name: "Lab" } });
	expect(await finishSlackApp(done.fetcher, app, "code")).toEqual({ botToken: "xoxb-1", owner: "U1", team: "Lab" });
	const error = await finishSlackApp(recorder({ ok: false, error: "invalid_code" }).fetcher, app, "private-code").catch(
		(reason: Error) => reason.message,
	);
	expect(error).toBe("Slack oauth.v2.access: invalid_code");
});

test("a Discord bot gets the message intent without losing its other flags", async () => {
	const { calls, fetcher } = recorder({ id: "123456789012345678", name: "red", flags: 1 << 15 });
	const bot = await prepareDiscordBot(fetcher, "aaa.bbb.ccc");
	expect(bot.inviteUrl).toContain("client_id=123456789012345678");
	expect(JSON.parse(String(calls[1]?.init.body))).toEqual({ flags: (1 << 15) | (1 << 19) });
	const ready = recorder({ id: "1", name: "red", flags: 1 << 19 });
	await prepareDiscordBot(ready.fetcher, "aaa.bbb.ccc");
	expect(ready.calls).toHaveLength(1);
});
