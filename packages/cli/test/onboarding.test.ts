import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import { type AccountRunner, AiAccount } from "../src/ai-account";
import { Onboarding, type OnboardingOptions, type OnboardingServer, serveOnboarding } from "../src/onboarding";

const VERSION = "0.24.1";
const KEY = "sk-test-key-0123456789";
const SLACK_BOT = "xoxb-test-bot-token";
const SLACK_APP = "xapp-test-app-token";

/** Stands in for `gjc auth-broker login`: prints the URL in two chunks, then accepts one code. */
const FAKE_GJC = `#!/bin/sh
printf '\\nOpen this URL in your browser:\\nhttps://login.exa'
sleep 0.1
printf 'mple/authorize?state=abc\\nWaiting\\n'
read code
if [ "$code" = "good" ]; then echo saved; exit 0; fi
echo "Error: the code was rejected" >&2
echo "    at somewhere (file.js:1:1)" >&2
exit 1
`;

let root: string;
let home: string;
let commands: { command: readonly string[]; env: Record<string, string> }[];
let modelAnswer: { exitCode: number; stdout: string; stderr: string };
let server: OnboardingServer | undefined;

beforeEach(async () => {
	root = await mkdtemp(join(tmpdir(), "gajaeway-onboarding-"));
	home = join(root, "home");
	await mkdir(join(root, "bin"));
	await writeFile(join(root, "bin", "package.json"), JSON.stringify({ gjc: { version: VERSION } }));
	await writeFile(join(root, "bin", "gajaeway-gateway"), "#!/bin/sh\n", { mode: 0o755 });
	commands = [];
	modelAnswer = { exitCode: 0, stdout: "OK\n", stderr: "" };
});
afterEach(async () => {
	await server?.stop();
	server = undefined;
	await rm(root, { recursive: true, force: true });
});

const accountRunner: AccountRunner = async (command, { env }) => {
	commands.push({ command, env });
	if (command.includes("-p")) return modelAnswer;
	if (command.includes("provision")) {
		const manifest = homeLayout(home).brokerProvisionManifest;
		await mkdir(dirname(manifest), { recursive: true });
		await writeFile(manifest, "{}");
	}
	return { exitCode: 0, stdout: "", stderr: "" };
};

const gjcInstallRunner = async (command: readonly string[], cwd: string) => {
	if (command.at(-1) === "--version") return { exitCode: 0, stdout: `gjc/${VERSION}\n`, stderr: "" };
	const executable = join(cwd, "node_modules", ".bin", "gjc");
	await mkdir(dirname(executable), { recursive: true });
	await writeFile(executable, FAKE_GJC);
	await chmod(executable, 0o755);
	return { exitCode: 0, stdout: "", stderr: "" };
};

function options(overrides: Partial<OnboardingOptions> = {}): OnboardingOptions {
	return {
		home,
		binDir: join(root, "bin"),
		env: { HOME: root, PATH: process.env.PATH },
		gjcInstallRunner,
		accountRunner,
		connected: async () => undefined,
		start: async () => {},
		connectTimeoutMs: 0,
		startFirstDay: async () => true,
		fetch: async (url) => {
			if (url.endsWith("/users.list"))
				return Response.json({
					ok: true,
					members: [
						{ id: "U002", name: "zoe" },
						{ id: "U001", profile: { display_name: "Ann" } },
						{ id: "U3", name: "gone", deleted: true },
						{ id: "U4", name: "robot", is_bot: true },
					],
				});
			return Response.json({ ok: true, bot_id: "B1", user: "gajae", user_id: "U9", team: "T", url: "wss://x" });
		},
		...overrides,
	};
}

async function until(condition: () => boolean): Promise<void> {
	for (let attempt = 0; attempt < 200 && !condition(); attempt++) await Bun.sleep(10);
	expect(condition()).toBe(true);
}

async function open(overrides: Partial<OnboardingOptions> = {}) {
	const onboarding = await Onboarding.open(options(overrides));
	server = serveOnboarding(onboarding);
	const { origin, hash } = new URL(server.url);
	const call = (path: string, body?: unknown, headers: Record<string, string> = { "x-setup-key": hash.slice(1) }) =>
		fetch(origin + path, body === undefined ? { headers } : { method: "POST", headers, body: JSON.stringify(body) });
	return { onboarding, origin, call };
}

const CHAT = { slackBotToken: SLACK_BOT, slackAppToken: SLACK_APP, slackOwnerId: "U001" };

describe("onboarding server", () => {
	test("needs the one-time key and the loopback host", async () => {
		const { call, origin } = await open();
		expect((await call("/api/state", undefined, {})).status).toBe(401);
		expect((await call("/api/launch", {}, { "x-setup-key": "0".repeat(64) })).status).toBe(401);
		expect((await fetch(`${origin}/`, { headers: { host: "evil.example" } })).status).toBe(403);
		const page = await fetch(`${origin}/`);
		expect(page.headers.get("content-security-policy")).toContain("default-src 'none'");
		expect((await call("/api/state")).status).toBe(200);
	});

	test("from an empty home to a running bot with an API key and Slack", async () => {
		let connected = false;
		const { onboarding, call } = await open({
			start: async (running) => {
				expect(running).toBe(false);
				connected = true;
			},
			connected: async () => (connected ? ["adapter-slack"] : undefined),
		});
		await onboarding.prepare();
		expect(onboarding.state.account.status).toBe("needed");
		await call("/api/account/key", { provider: "openrouter", key: KEY });
		expect(onboarding.state.account.status).toBe("ready");

		const people = (await (await call("/api/chat/slack-people", { slackBotToken: SLACK_BOT })).json()) as {
			people: unknown;
		};
		expect(people.people).toEqual([
			{ id: "U001", name: "Ann" },
			{ id: "U002", name: "zoe" },
		]);
		const answer = await (await call("/api/chat", CHAT)).text();
		for (const secret of [KEY, SLACK_BOT, SLACK_APP]) expect(answer).not.toContain(secret);
		expect(onboarding.state.chat).toMatchObject({ status: "ready", adapters: ["slack"] });

		const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
		expect(config).toMatchObject({
			model: "openrouter/openai/gpt-5.4",
			mentionAllowlist: ["U001"],
		});
		expect(await readFile(join(home, "broker.env"), "utf8")).toBe(`OPENROUTER_API_KEY=${KEY}\n`);
		expect((await stat(join(home, "broker.env"))).mode & 0o777).toBe(0o600);

		await call("/api/launch", {});
		await onboarding.finished;
		expect(onboarding.state.launch.status).toBe("done");
	});

	test("a key the model refuses is not stored, and is not echoed", async () => {
		const { onboarding, call } = await open();
		await onboarding.prepare();
		modelAnswer = { exitCode: 1, stdout: "", stderr: `401 invalid key ${KEY}\n` };
		await call("/api/account/key", { provider: "openai", key: KEY });
		expect(onboarding.state.account).toMatchObject({ status: "needed" });
		expect(onboarding.state.account.error).toContain("401 invalid key");
		expect(onboarding.state.account.error).not.toContain(KEY);
		expect(await Bun.file(join(home, "broker.env")).exists()).toBe(false);
	});

	test("sign-in shows the whole URL, takes a pasted code, and then checks the model", async () => {
		const { onboarding, call } = await open();
		await onboarding.prepare();
		await call("/api/account/login", { provider: "anthropic" });
		await until(() => onboarding.state.account.loginUrl !== undefined);
		expect(onboarding.state.account.loginUrl).toBe("https://login.example/authorize?state=abc");
		await call("/api/account/code", { code: "good" });
		await until(() => onboarding.state.account.status === "ready");
		expect(commands.at(-1)?.command).toContain("--model=anthropic/claude-sonnet-5");
	});

	test("a failed sign-in returns to the choice with the reason", async () => {
		const { onboarding, call } = await open();
		await onboarding.prepare();
		await call("/api/account/login", { provider: "openai-codex" });
		await until(() => onboarding.state.account.loginUrl !== undefined);
		await call("/api/account/code", { code: "bad" });
		await until(() => onboarding.state.account.status === "needed");
		expect(onboarding.state.account.error).toBe("Error: the code was rejected");
	});

	test("cancelling a sign-in frees the step for another choice", async () => {
		const { onboarding, call } = await open();
		await onboarding.prepare();
		await call("/api/account/login", { provider: "anthropic" });
		await call("/api/account/cancel", {});
		expect(onboarding.state.account).toEqual({ status: "needed" });
		await call("/api/account/key", { provider: "openai", key: KEY });
		expect(onboarding.state.account.status).toBe("ready");
	});

	test("a signed-in CLI is used as the engine, without the private GJC runtime", async () => {
		await writeFile(join(root, "bin", "agy"), "#!/bin/sh\necho 1.6.0\n", { mode: 0o755 });
		const { onboarding, call } = await open({
			env: { HOME: root, PATH: join(root, "bin") },
			gjcInstallRunner: async () => ({ exitCode: 1, stdout: "", stderr: "no bun here" }),
		});
		await onboarding.prepare();
		expect(onboarding.state.gjc.status).toBe("failed");
		expect(onboarding.state.clis).toEqual(["agy"]);
		expect((await call("/api/account/key", { provider: "openai", key: KEY })).status).toBe(400);
		modelAnswer = { exitCode: 1, stdout: "", stderr: "Error: Please sign in" };
		await call("/api/account/cli", { engine: "agy" });
		expect(onboarding.state.account).toEqual({ status: "needed", error: "agy: Error: Please sign in" });
		modelAnswer = { exitCode: 0, stdout: "OK", stderr: "" };
		await call("/api/account/cli", { engine: "agy" });
		expect(onboarding.state.account.status).toBe("ready");
		expect((await call("/api/account/cli", { engine: "/bin/sh" })).status).toBe(400);
	});

	test("an adapter that never connects is a failure, not a finished setup", async () => {
		const { onboarding, call } = await open();
		await onboarding.prepare();
		await call("/api/account/key", { provider: "openai", key: KEY });
		await call("/api/chat", CHAT);
		await onboarding.launch();
		expect(onboarding.state.launch).toMatchObject({ status: "failed" });
		expect(onboarding.state.launch.error).toContain("adapter-slack");
	});

	test("nothing starts before both steps are finished", async () => {
		const { onboarding, call } = await open();
		await onboarding.prepare();
		await call("/api/launch", {});
		expect(onboarding.state.launch.status).toBe("idle");
		expect((await call("/api/chat", { ...CHAT, slackOwnerId: "" })).status).toBe(400);
		expect((await call("/api/chat", { ...CHAT, slackAppToken: "" })).status).toBe(400);
	});

	test("on a running bot only the account changes, applied by a restart", async () => {
		await mkdir(home, { recursive: true });
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, model: "openai/gpt-5.4" }));
		await writeFile(join(home, "adapter-slack.json"), "{}");
		let restarts = 0;
		const { onboarding, call } = await open({
			connected: async () => ["adapter-slack"],
			start: async (running) => {
				expect(running).toBe(true);
				restarts++;
			},
		});
		await onboarding.prepare();
		expect(onboarding.state.running).toBe(true);
		expect((await call("/api/chat", CHAT)).status).toBe(400);
		await call("/api/account/key", { provider: "google", key: KEY });
		await call("/api/launch", {});
		await onboarding.finished;
		expect(restarts).toBe(1);
		const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
		expect(config).toEqual({ schemaVersion: 1, model: "google/gemini-2.5-pro" });
	});
});

describe("AiAccount", () => {
	const account = (run: AccountRunner = accountRunner) =>
		new AiAccount({
			home,
			binDir: join(root, "bin"),
			env: { HOME: root, PATH: "/usr/bin", OPENAI_API_KEY: "shell-only-key" },
			gjcInstallRunner,
			run,
		});

	test("creates an empty GJC profile for someone who never used GJC", async () => {
		let seeded = false;
		await account(async (command, context) => {
			if (command.includes("accounts")) seeded = true;
			if (command.includes("provision") && !seeded)
				return { exitCode: 1, stdout: "", stderr: "broker_agent_provision agent_source_missing: source=x" };
			return accountRunner(command, context);
		}).prepare();
		expect(seeded).toBe(true);
	});

	test("a second prepare leaves the agent directory alone", async () => {
		await account().prepare();
		commands = [];
		await account().prepare();
		expect(commands).toEqual([]);
	});

	test("the check does not count a key that exists only in this shell", async () => {
		await account().prepare();
		await account().check("openai/gpt-5.4");
		expect(commands.at(-1)?.env).not.toHaveProperty("OPENAI_API_KEY");
	});

	test("replacing one key keeps the other lines of broker.env", async () => {
		await account().prepare();
		await writeFile(join(home, "broker.env"), "OTHER=1\nOPENAI_API_KEY=old-key-value\n");
		await account().useApiKey("openai", KEY);
		expect(await readFile(join(home, "broker.env"), "utf8")).toBe(`OTHER=1\nOPENAI_API_KEY=${KEY}\n`);
		expect((await account().useApiKey("openai", "two\nlines-here")).check.ok).toBe(false);
	});
});
