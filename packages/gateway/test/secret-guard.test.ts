import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import type { ChatMessagePayload, ChatProgressPayload, Frame } from "@gajae-gateway/protocol";
import { renderStatusActivity } from "../../adapter-discord/src/status-message";
import type { GatewayConfig } from "../src/config";
import { SecretGuard, type SecretSources, secretSourcesFromEnv } from "../src/guard/secret-guard";
import { mainThreadActivityBuffer, readMainThreadOperation } from "../src/main-thread-activity";
import {
	activeSessionPrincipalTokens,
	sessionPrincipalToken,
	verifySessionPrincipalToken,
} from "../src/orchestrator/session-principal";
import type { TailFrame } from "../src/orchestrator/tail-runner";
import { deriveActivity } from "../src/server/activity";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromResponder } from "./session-port.fake";

// Fake credentials only, assembled at runtime so no literal in this file has a
// live credential's shape (push protection, scanners).
const fake = {
	slackBot: ["xo", "xb-", "1234567890", "-", "0987654321", "-", "AbCdEfGhIjKlMnOpQrStUvWx"].join(""),
	slackApp: ["xa", "pp-1-", "A0123456789", "-", "1234567890123", "-", "abcdef0123456789abcdef0123456789"].join(""),
	anthropic: ["sk", "-ant-", "oat01-", "Zm9vYmFyYmF6cXV4", "_quuxCORGEgrault-garply123"].join(""),
	openai: ["sk", "-proj-", "Q1w2E3r4T5y6U7i8O9p0", "AsDfGhJkL1234567890zxcv"].join(""),
	jwt: [
		"ey",
		"JhbGciOiJSUzI1NiJ9",
		".",
		"ey",
		"JzdWIiOiJ1c2VyLTEyMyIsImV4cCI6MTd9",
		".",
		"c2lnbmF0dXJlLXZhbHVlLTEyMzQ1Njc4OTA",
	].join(""),
	github: ["gh", "p_", "aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5"].join(""),
	githubPat: [
		"github",
		"_pat_",
		"11ABCDEFG0123456789_",
		"abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUV",
	].join(""),
	aws: ["AK", "IA", "IOSFODNN7EXAMPLE"].join(""),
	opengateway: ["ap", "ik_", "0123456789abcdef0123456789abcdef"].join(""),
	pem: [
		"-----BEGIN ",
		"OPENSSH PRIVATE KEY-----\n",
		"b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW\n",
		"-----END ",
		"OPENSSH PRIVATE KEY-----",
	].join(""),
	// An opaque value with no recognisable format: only exact matching can catch it.
	opaque: "Zr8qLm2VxN4tPw7Kc9HdJb3FgYs6",
	opaqueRefresh: "Pq7Wm3Ns9Kx2Lc8Vb4Zt6Hy1Jd5Rf0Gw",
	opaqueSession: ["Vb7K", "m2Qx", "9Np4", "sR6t", "1Yc8", "aD3f", "G5hJ"].join(""),
};

const directories: string[] = [];
function tempDir(prefix: string): string {
	const dir = mkdtempSync(join(tmpdir(), prefix));
	directories.push(dir);
	return dir;
}
let server: GatewayServer | undefined;
afterEach(async () => {
	await server?.stop();
	server = undefined;
	for (const dir of directories.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function guard(sources: Partial<SecretSources> = {}, logs: string[] = []): SecretGuard {
	return new SecretGuard({ files: [], envNames: [], env: {}, ...sources }, { log: (line) => logs.push(line) });
}

describe("format patterns", () => {
	const cases: [keyof typeof fake, string][] = [
		["slackBot", "slack_token"],
		["slackApp", "slack_token"],
		["anthropic", "anthropic_key"],
		["openai", "openai_key"],
		["jwt", "jwt"],
		["github", "github_token"],
		["githubPat", "github_token"],
		["aws", "aws_access_key"],
		["opengateway", "opengateway_key"],
		["pem", "private_key"],
	];
	for (const [name, kind] of cases)
		test(`${name} is redacted as ${kind}`, () => {
			const result = guard().redact(`here it is: ${fake[name]} (done)`);
			expect(result.text).toBe(`here it is: [REDACTED:${kind}] (done)`);
			expect(result.counts).toEqual({ [kind]: 1 });
		});

	test("a bearer header keeps the scheme and loses the token", () => {
		const token = "abcdefghijklmnopqrstuvwxyz";
		expect(guard().redact(`curl -H "Authorization: Bearer ${token}" x`).text).toBe(
			'curl -H "Authorization: Bearer [REDACTED:bearer_token]" x',
		);
	});

	test("bearer scheme matching is case-insensitive", () => {
		const token = "abcdefghijklmnopqrstuvwxyz";
		for (const scheme of ["BEARER", "bEaReR"])
			expect(guard().redact(`Authorization: ${scheme} ${token}`).text).toBe(
				`Authorization: ${scheme} [REDACTED:bearer_token]`,
			);
	});

	test("a PEM block without its END line is redacted to the end of the text", () => {
		const truncated = fake.pem.slice(0, fake.pem.indexOf("-----END"));
		expect(guard().redact(`key:\n${truncated}`).text).toBe("key:\n[REDACTED:private_key]");
	});
});

describe("ordinary text is left alone", () => {
	const ordinary = [
		"commit 84ad983c1f0e5b2a7d4c6e8f9a0b1c2d3e4f5a6b fixed it",
		"session id 3f2b8c1e-9a7d-4e6f-b5c4-1d2e3f4a5b6c",
		`![chart](data:image/png;base64,${Buffer.from("PNG fake image bytes ".repeat(40)).toString("base64")})`,
		"use sk-learn-style pipelines; the sk-ant- prefix marks Anthropic keys",
		"Bearer tokens must never be posted; the bearer short-token is fine",
		"https://github.com/Yeachan-Heo/gajae-way/pull/421#issuecomment-1234567890",
		"형님, 점심은 국밥이 답입니다. eyJ로 시작하면 JWT일 수 있어요.",
		"AKIA alone, apik_ alone, xoxb- alone, ghp_ alone",
	];
	for (const text of ordinary)
		test(JSON.stringify(text.slice(0, 40)), () => {
			const g = guard({ env: { OG_API_KEY: fake.opaque } });
			expect(g.redact(text)).toEqual({ text, counts: {} });
		});
});

describe("exact values", () => {
	test("an env secret is redacted raw, split by whitespace and quotes, reversed, base64 and hex", () => {
		const g = guard({ env: { OG_API_KEY: fake.opaque } });
		const value = fake.opaque;
		const variants = [
			value,
			`${value.slice(0, 10)} ${value.slice(10, 20)}\n${value.slice(20)}`,
			`"${value.slice(0, 14)}" + "${value.slice(14)}"`,
			Array.from(value).reverse().join(""),
			Buffer.from(value).toString("base64"),
			Buffer.from(`prefix:${value}`).toString("base64"),
			Buffer.from(`ab${value}`).toString("base64url"),
			Buffer.from(value).toString("hex"),
			Buffer.from(value).toString("hex").toUpperCase(),
			value.split("").join("\u200b"),
		];
		for (const variant of variants) {
			const result = g.redact(`value: ${variant} end`);
			expect(result.counts).toEqual({ known_secret: 1 });
			expect(result.text.startsWith("value: ")).toBe(true);
			expect(result.text).toContain("[REDACTED:known_secret]");
			// The middle of the encoded value is gone; at most an alignment tail of a few characters survives.
			const middle = Math.floor(variant.length / 2);
			expect(result.text).not.toContain(variant.slice(middle - 4, middle + 4));
			expect(result.text.endsWith(" end")).toBe(true);
		}
	});

	test("a 16+ character fragment of a known value is redacted; a short one is not", () => {
		const g = guard({ env: { OG_API_KEY: fake.opaque } });
		expect(g.redact(`frag ${fake.opaque.slice(4, 22)}`).counts).toEqual({ known_secret: 1 });
		expect(g.redact(`last four ${fake.opaque.slice(-4)}`).counts).toEqual({});
	});

	test("progress redaction matches configured short secrets by full value and across fields", () => {
		const shortSecret = "s7K2p9";
		const g = guard({ env: { SHORT_TOKEN: shortSecret } });
		const variants = [
			shortSecret,
			Array.from(shortSecret).reverse().join(""),
			Buffer.from(shortSecret).toString("hex"),
			Buffer.from(shortSecret).toString("hex").toUpperCase(),
			Buffer.from(shortSecret).toString("base64"),
			Buffer.from(shortSecret).toString("base64url"),
		];
		for (const variant of variants)
			expect(g.redactProgress(`value ${variant} done`).text).toBe("value [REDACTED:known_secret] done");
		expect(g.redactProgress("partial s7K2 done").counts).toEqual({});
		const split = g.redactFields(["prefix s7K", "ordinary filler", "2p9 suffix"]);
		expect(JSON.stringify(split.fields)).not.toContain("s7K");
		expect(JSON.stringify(split.fields)).not.toContain("2p9");
		const reversed = Array.from(shortSecret).reverse().join("");
		const reversedSplit = g.redactFields(["start 9p2", "ordinary filler", "K7s end"]);
		expect(JSON.stringify(reversedSplit.fields)).not.toContain(reversed);
		const encodedSplit = g.redactFields(["start czdL", "ordinary filler", "MnA5 end"]);
		expect(JSON.stringify(encodedSplit.fields)).not.toContain("czdL");
		expect(JSON.stringify(encodedSplit.fields)).not.toContain("MnA5");
	});

	test("progress redaction does not trust marker-shaped transcript text", () => {
		const shortSecret = "s7K2p9";
		const g = guard({ env: { SHORT_TOKEN: shortSecret } });
		const result = g.redactProgress(`deploy [REDACTED:${shortSecret}] complete`);
		expect(result.text).not.toContain(shortSecret);
		expect(result.counts).toEqual({ known_secret: 1 });
		const fields = g.redactFields([`deploy [REDACTED:${shortSecret}]`, "complete"]);
		expect(JSON.stringify(fields.fields)).not.toContain(shortSecret);
	});

	test("cross-field redaction fails closed over its input budget", () => {
		const secret = "Zq9vW3xY7tP2mK5nR8sL";
		const g = guard({ env: { DEPLOY_TOKEN: secret } });
		const huge = `${`x`.repeat(70_000)} ${secret}`;
		const result = g.redactFields([`prefix ${huge}`, "tail ordinary"]);
		expect(result.fields).toEqual(["[REDACTED:known_secret]", "[REDACTED:known_secret]"]);
		expect(result.counts).toEqual({ known_secret: 2 });
	});

	test("progress redaction matches long-secret prefixes and suffixes", () => {
		const secret = "Z9y8X7w6V5u4T3s2";
		const g = guard({ env: { PARTIAL_TOKEN: secret } });
		const prefix = secret.slice(0, 15);
		const suffix = secret.slice(1);
		expect(g.redactProgress(`prefix ${prefix} done`).text).toBe("prefix [REDACTED:known_secret] done");
		expect(g.redactProgress(`suffix ${suffix} done`).text).toBe("suffix [REDACTED:known_secret] done");
	});

	test("cross-field redaction handles fragments emitted out of order", () => {
		const secret = "Zq9vW3xY7tP2mK5nR8sL";
		const g = guard({ env: { DEPLOY_TOKEN: secret } });
		const outOfOrder = g.redactFields([
			`suffix ${secret.slice(10)}`,
			"ordinary filler",
			`prefix ${secret.slice(0, 10)}`,
		]);
		const joined = JSON.stringify(outOfOrder.fields);
		expect(joined).not.toContain(secret);
		expect(joined).not.toContain(secret.slice(0, 10));
		expect(joined).not.toContain(secret.slice(10));
		expect(joined).toContain("REDACTED");
		const shortSecret = "s7K2p9";
		const short = guard({ env: { SHORT_TOKEN: shortSecret } });
		const shortOrder = short.redactFields(["start K7s", "ordinary filler", "9p2 end"]);
		const shortJoined = JSON.stringify(shortOrder.fields);
		expect(shortJoined).not.toContain("K7s");
		expect(shortJoined).not.toContain("9p2");
	});

	test("env names: secret-named values and explicit names count, pointer names do not", () => {
		const g = guard({
			env: {
				SLACK_BOT_TOKEN_FILE: "/secrets/slack/slack-bot-token",
				GAJAEWAY_SECRET_GUARD_FILES: "/secrets/slack:/secrets/model-auth",
				CUSTOM_THING: fake.opaque,
				SESSION_COOKIE: fake.opaqueRefresh,
				HOME: "/data/home/with/a/long/path",
			},
			envNames: ["CUSTOM_THING"],
		});
		expect(g.knownSecrets).toBe(2);
		expect(g.redact("token file is /secrets/slack/slack-bot-token").counts).toEqual({});
		expect(g.redact(fake.opaque).text).toBe("[REDACTED:known_secret]");
		expect(g.redact(fake.opaqueRefresh).text).toBe("[REDACTED:known_secret]");
	});

	test("secret files: plain files, Kubernetes secret mounts and credential JSON", () => {
		const root = tempDir("secret-guard-files-");
		const slack = join(root, "slack");
		const data = join(slack, "..2026_10_06");
		mkdirSync(data, { recursive: true });
		writeFileSync(join(data, "slack-bot-token"), `${fake.opaque}\n`);
		symlinkSync(join("..2026_10_06", "slack-bot-token"), join(slack, "slack-bot-token"));
		const codex = join(root, "model-auth", "openai-codex");
		mkdirSync(codex, { recursive: true });
		writeFileSync(
			join(codex, "auth.json"),
			JSON.stringify({
				OPENAI_API_KEY: null,
				tokens: {
					refresh_token: fake.opaqueRefresh,
					session: fake.opaqueSession,
					account_id: "3f2b8c1e-9a7d-4e6f-b5c4-1d2e3f4a5b6c",
				},
				last_refresh: "2026-10-06T11:22:33.123456Z",
			}),
		);
		const g = guard({ files: [slack, join(root, "model-auth"), join(root, "missing")] });
		expect(g.knownSecrets).toBe(3);
		expect(g.redact(`a ${fake.opaque} b ${fake.opaqueRefresh} c ${fake.opaqueSession}`).text).toBe(
			"a [REDACTED:known_secret] b [REDACTED:known_secret] c [REDACTED:known_secret]",
		);
		// Metadata under credential-looking keys is not a secret.
		expect(
			g.redact("account 3f2b8c1e-9a7d-4e6f-b5c4-1d2e3f4a5b6c refreshed 2026-10-06T11:22:33.123456Z").counts,
		).toEqual({});
	});

	test("configured secret directories include hidden credential files", () => {
		const root = tempDir("secret-guard-hidden-file-");
		writeFileSync(join(root, ".access-token"), fake.opaque);
		const g = guard({ files: [root] });
		expect(g.redact(fake.opaque).text).toBe("[REDACTED:known_secret]");
	});

	test("gjc agent.db credentials are indexed and a refreshed token is picked up on reload", () => {
		const dir = tempDir("secret-guard-gjc-");
		const path = join(dir, "agent.db");
		const db = new Database(path);
		db.run("CREATE TABLE auth_credentials (id INTEGER PRIMARY KEY, provider TEXT, data TEXT)");
		const insert = db.query("INSERT INTO auth_credentials (provider, data) VALUES (?, ?)");
		insert.run(
			"anthropic",
			JSON.stringify({ access: fake.opaque, refresh: fake.opaqueRefresh, expires: 1, email: "owner@example.com" }),
		);
		let now = 0;
		const g = new SecretGuard(
			{ files: [], envNames: [], env: {}, gjcDatabase: path },
			{ now: () => now, log: () => {} },
		);
		expect(g.redact(fake.opaqueRefresh).counts).toEqual({ known_secret: 1 });
		expect(g.redact("mail owner@example.com").counts).toEqual({});
		const rotated = "Mn5Bv8Cx2Zl4Kj7Hg1Fd9Sa3Qw6Er0Ty";
		db.run("UPDATE auth_credentials SET data = ?", [JSON.stringify({ access: fake.opaque, refresh: rotated })]);
		expect(g.redact(rotated).counts).toEqual({});
		now = 30_000;
		expect(g.redact(rotated).counts).toEqual({ known_secret: 1 });
		db.close();
	});

	test("configured operator dataSource credentials stay indexed when filtered from the broker database", () => {
		const directory = tempDir("secret-guard-operator-");
		const home = join(directory, "home");
		const agentDir = join(directory, "broker-agent");
		const operatorDataSource = join(directory, "operator-data-source");
		mkdirSync(agentDir, { recursive: true });
		mkdirSync(operatorDataSource, { recursive: true });
		mkdirSync(homeLayout(home).brokerProvisionDir, { recursive: true });
		writeFileSync(
			homeLayout(home).brokerProvisionManifest,
			JSON.stringify({
				version: 3,
				genId: "gen123",
				source: join(directory, "operator-agent"),
				dataSource: operatorDataSource,
				agentDir,
				entries: {},
			}),
		);
		const brokerDb = new Database(join(agentDir, "agent.db"));
		brokerDb.run(
			"CREATE TABLE auth_credentials (id INTEGER PRIMARY KEY, provider TEXT, credential_type TEXT, data TEXT)",
		);
		brokerDb
			.query("INSERT INTO auth_credentials (provider, credential_type, data) VALUES (?, ?, ?)")
			.run("github", "api_key", JSON.stringify({ token: "github-safe-token" }));
		brokerDb.close();
		const operatorToken = "Qm4Zp7Xc2Vn9Lk5Rt8Hb3Yw6Jf1Sd0Ga";
		const operatorDb = new Database(join(operatorDataSource, "agent.db"));
		operatorDb.run(
			"CREATE TABLE auth_credentials (id INTEGER PRIMARY KEY, provider TEXT, credential_type TEXT, data TEXT)",
		);
		operatorDb
			.query("INSERT INTO auth_credentials (provider, credential_type, data) VALUES (?, ?, ?)")
			.run("anthropic", "oauth", JSON.stringify({ access: fake.opaque, refresh: operatorToken }));
		operatorDb.close();
		const sources = secretSourcesFromEnv({}, agentDir, home);
		expect(sources.gjcDatabase).toBe(join(agentDir, "agent.db"));
		expect(sources.operatorDatabase).toBe(join(operatorDataSource, "agent.db"));
		let now = 0;
		const g = new SecretGuard(sources, { now: () => now, log: () => {} });
		const frame = {
			v: "0.1",
			type: "event",
			event: "chat.message",
			payload: {
				turnId: "t",
				origin: { platform: "slack", kind: "channel", conversationId: "C1" },
				role: "assistant",
				text: `source credential ${operatorToken}`,
				final: true,
			},
		} as Frame;
		const guarded = g.guardFrame(frame) as Extract<Frame, { type: "event" }>;
		expect((guarded.payload as ChatMessagePayload).text).toBe("source credential [REDACTED:known_secret]");
		expect(JSON.stringify(guarded)).not.toContain(operatorToken);
		const rotated = "Bn7Kx2Qm9Wp4Zs6Vc1Lt8Hd3Rf5Gy0Ja";
		const rotatedDb = new Database(join(operatorDataSource, "agent.db"));
		rotatedDb
			.query("UPDATE auth_credentials SET data = ? WHERE provider = 'anthropic'")
			.run(JSON.stringify({ access: fake.opaque, refresh: rotated }));
		rotatedDb.close();
		expect(g.redact(rotated).counts).toEqual({});
		now = 30_000;
		expect(g.redact(rotated).counts).toEqual({ known_secret: 1 });
	});

	test("a missing agent.db or an unrelated database is not an error", () => {
		const dir = tempDir("secret-guard-nodb-");
		const other = join(dir, "other.db");
		new Database(other).close();
		expect(guard({ gjcDatabase: join(dir, "absent.db") }).knownSecrets).toBe(0);
		expect(guard({ gjcDatabase: other }).knownSecrets).toBe(0);
	});

	test("sources come from GAJAEWAY_SECRET_GUARD_FILES, GAJAEWAY_SECRET_GUARD_ENV and the agent dir", () => {
		const sources = secretSourcesFromEnv(
			{ GAJAEWAY_SECRET_GUARD_FILES: "/secrets/slack:/secrets/model-auth", GAJAEWAY_SECRET_GUARD_ENV: "A, B" },
			"/data/home/.gjc/agent",
			"/data/gajaeway",
		);
		expect(sources.files).toEqual(["/data/gajaeway/secrets", "/secrets/slack", "/secrets/model-auth"]);
		expect(sources.envNames).toEqual(["A", "B"]);
		expect(sources.gjcDatabase).toBe("/data/home/.gjc/agent/agent.db");
	});
});

describe("frames", () => {
	const origin = { platform: "slack", kind: "channel", conversationId: "C1" } as const;
	const message = (text: string, extra: Record<string, unknown> = {}): Frame =>
		({
			v: "0.1",
			type: "event",
			event: "chat.message",
			payload: { turnId: "t", origin, role: "assistant", text, final: true, ...extra },
		}) as Frame;

	test("raw session-principal token echo is redacted, with lifecycle updates on rotation and rebind", async () => {
		const directory = tempDir("secret-guard-principal-");
		const store = await Store.open(join(directory, "gateway.db"));
		try {
			const key = "discord/channel/session-principal";
			store.transaction((tx) => store.bindings.bind(tx, key, "session-a"));
			const token = sessionPrincipalToken(store, key, 0);
			const logs: string[] = [];
			const g = guard({ dynamicValues: () => activeSessionPrincipalTokens(store) }, logs);
			const out = g.guardFrame(message(`echoed ${token}`)) as Extract<Frame, { type: "event" }>;
			expect((out.payload as ChatMessagePayload).text).toBe("echoed [REDACTED:known_secret]");
			store.transaction((tx) => store.bindings.rotateEpoch(tx, key));
			g.refreshSecrets();
			expect(g.redact(`echoed ${token}`).text).toBe(`echoed ${token}`);
			const next = sessionPrincipalToken(store, key, 1);
			store.transaction((tx) => store.bindings.bindAtEpoch(tx, key, "session-b", 1));
			g.refreshSecrets();
			expect(g.redact(`echoed ${next}`).text).toBe("echoed [REDACTED:known_secret]");
			expect(logs).toContain("secret_guard_redacted event=chat.message kinds=known_secret:1");
		} finally {
			store.close();
		}
	});

	test("the session-principal verifier redacts every encoding the window index covers", async () => {
		const directory = tempDir("secret-guard-verifier-");
		const store = await Store.open(join(directory, "gateway.db"));
		try {
			const key = "discord/channel/verifier";
			store.transaction((tx) => store.bindings.bind(tx, key, "session-a"));
			const token = sessionPrincipalToken(store, key, 0);
			const g = guard({
				sessionPrincipalVerifier: (candidate) => verifySessionPrincipalToken(store, candidate) !== undefined,
			});
			const forms = [token, Array.from(token).reverse().join(""), Buffer.from(token).toString("hex")];
			for (const prefix of ["", "x", "xy"])
				for (const encoding of ["base64", "base64url"] as const)
					forms.push(Buffer.from(`${prefix}${token}`).toString(encoding));
			forms.push(Buffer.from(`{"token":"${token}","한글":1}`).toString("base64"));
			for (const form of forms) {
				expect(g.redact(`see ${form} ok`).text).toBe("see [REDACTED:known_secret] ok");
				expect(g.redact(`see ${form.slice(0, 40)}\n${form.slice(40)} ok`).text).toBe("see [REDACTED:known_secret] ok");
			}
			const stale = Buffer.from(sessionPrincipalToken(store, key, 7)).toString("base64");
			expect(g.redact(`see ${stale} ok`).text).toBe(`see ${stale} ok`);
		} finally {
			store.close();
		}
	});

	test("repeated encoded token prefixes keep redaction time bounded", () => {
		const g = guard({ sessionPrincipalVerifier: () => false });
		const prefix = Buffer.from("gwp1.").toString("base64").slice(0, 6);
		const plausible = Buffer.from("gwp1.AAAAAAAA-").toString("base64").replaceAll("=", "");
		for (const unit of [prefix, plausible]) {
			const text = unit.repeat(Math.ceil(400_000 / unit.length));
			const startedAt = performance.now();
			expect(g.redact(text).text).toBe(text);
			expect(performance.now() - startedAt).toBeLessThan(3_000);
		}
	});

	test("a run repeating a live encoded token is redacted once, in bounded time", () => {
		const token = `gwp1.${"A".repeat(45)}.${"B".repeat(43)}`;
		const g = guard({ sessionPrincipalVerifier: (candidate) => candidate === token });
		const pad = " ".repeat(3 - (token.length % 3));
		const run = Buffer.from(token + pad)
			.toString("base64")
			.repeat(3_000);
		const startedAt = performance.now();
		expect(g.redact(`see ${run} ok`).text).toBe("see [REDACTED:known_secret] ok");
		expect(performance.now() - startedAt).toBeLessThan(3_000);
	});

	test("closed dynamic source does not break redaction", async () => {
		const directory = tempDir("secret-guard-closed-dynamic-");
		const store = await Store.open(join(directory, "gateway.db"));
		const key = "discord/channel/closed-dynamic";
		store.transaction((tx) => store.bindings.bind(tx, key, "session-a"));
		const token = sessionPrincipalToken(store, key, 0);
		const g = guard({ env: { OG_API_KEY: fake.opaque }, dynamicValues: () => activeSessionPrincipalTokens(store) });
		expect(g.redact(`token ${token}`).text).toBe("token [REDACTED:known_secret]");
		store.close();
		g.refreshSecrets();
		expect(() => g.redact(`token ${token} and key ${fake.opaque}`)).not.toThrow();
		expect(g.redact(`key ${fake.opaque}`).text).toBe("key [REDACTED:known_secret]");
	});

	test("chat.message text and voiceText are redacted and the log names kinds and counts only", () => {
		const logs: string[] = [];
		const g = guard({ env: { OG_API_KEY: fake.opaque } }, logs);
		const out = g.guardFrame(
			message(`key ${fake.opaque} and ${fake.slackBot}`, { voiceText: `say ${fake.opaque}` }),
		) as Extract<Frame, { type: "event" }>;
		const payload = out.payload as ChatMessagePayload;
		expect(payload.text).toBe("key [REDACTED:known_secret] and [REDACTED:slack_token]");
		expect(payload.voiceText).toBe("say [REDACTED:known_secret]");
		expect(payload.turnId).toBe("t");
		const redacted = logs.filter((line) => line.startsWith("secret_guard_redacted"));
		expect(redacted).toEqual(["secret_guard_redacted event=chat.message kinds=known_secret:2,slack_token:1"]);
		for (const line of logs) {
			expect(line).not.toContain(fake.opaque.slice(0, 6));
			expect(line).not.toContain(fake.opaque.slice(-4));
		}
	});

	test("chat.progress activity is redacted; clean frames, reactions and other events are returned as-is", () => {
		const g = guard();
		const progress = {
			v: "0.1",
			type: "event",
			event: "chat.progress",
			payload: {
				turnId: "t",
				origin,
				elapsedMs: 1,
				toolCalls: 1,
				outputTokens: 1,
				activity: { kind: "tool", label: "bash", detail: `curl -H "Authorization: Bearer ${fake.jwt}"` },
			},
		} as Frame;
		const guardedProgress = g.guardFrame(progress) as Extract<Frame, { type: "event" }>;
		expect((guardedProgress.payload as ChatProgressPayload).activity?.detail).toBe(
			'curl -H "Authorization: Bearer [REDACTED:jwt]"',
		);
		const clean = message("nothing to see");
		expect(g.guardFrame(clean)).toBe(clean);
		const reaction = message("👀", { reaction: { emoji: "👀", targetMessageId: "m1" } });
		expect(g.guardFrame(reaction)).toBe(reaction);
		const response = {
			v: "0.1",
			type: "response",
			id: "r",
			ok: true,
			result: { text: fake.slackBot },
		} as unknown as Frame;
		expect(g.guardFrame(response)).toBe(response);
	});

	test("chat.progress short configured secrets are redacted from tool activity and never rendered in status", () => {
		const shortSecret = "s7K2p9";
		const logs: string[] = [];
		const g = guard({ env: { SHORT_TOKEN: shortSecret } }, logs);
		const origin = { platform: "discord", kind: "channel", conversationId: "chan-1" } as const;
		const activity = deriveActivity(
			{
				kind: "unknown",
				rawKind: "tool_execution_start",
				payload: { toolName: "bash", intent: `deploy ${shortSecret} now` },
				steerEcho: false,
				idle: false,
			} as TailFrame,
			undefined,
		);
		const progress = {
			v: "0.1",
			type: "event",
			event: "chat.progress",
			payload: {
				turnId: "t",
				origin,
				elapsedMs: 1,
				toolCalls: 1,
				outputTokens: 1,
				activity,
				statusMessageAllowed: true,
			},
		} as Frame;
		const guarded = g.guardFrame(progress) as Extract<Frame, { type: "event" }>;
		const payload = guarded.payload as ChatProgressPayload;
		const rendered = renderStatusActivity(payload.activity);
		expect(rendered).toBe("bash");
		expect(rendered).not.toContain(shortSecret);
		expect(rendered).not.toContain("deploy");
		expect(payload.activity?.detail).toContain("[REDACTED:known_secret]");
		expect(payload.activity?.detail).not.toContain(shortSecret);
		expect(payload.turnId).toBe("t");
		expect(payload.statusMessageAllowed).toBe(true);
		expect(payload.activity?.kind).toBe("tool");
		expect(payload.activity?.label).toBe("bash");
		expect(logs.filter((line) => line.startsWith("secret_guard_redacted"))).toEqual([
			"secret_guard_redacted event=chat.progress kinds=known_secret:1",
		]);
		const cleanProgress = {
			v: "0.1",
			type: "event",
			event: "chat.progress",
			payload: {
				turnId: "t",
				origin,
				elapsedMs: 1,
				toolCalls: 1,
				outputTokens: 1,
				activity: { kind: "tool", label: "bash", detail: "Running tests" },
				statusMessageAllowed: true,
			},
		} as Frame;
		expect(g.guardFrame(cleanProgress)).toBe(cleanProgress);
	});

	test("a secret straddling the activity length limit is redacted before truncation", () => {
		const shortSecret = "s7K2p9";
		const g = guard({ env: { SHORT_TOKEN: shortSecret } }, []);
		const activity = deriveActivity(
			{
				kind: "unknown",
				rawKind: "tool_execution_start",
				payload: { toolName: "bash", intent: `${"a ".repeat(58)}${shortSecret} now` },
				steerEcho: false,
				idle: false,
			} as TailFrame,
			undefined,
			(text) => g.redactProgress(text).text,
		);
		expect(activity?.detail).toHaveLength(120);
		expect(activity?.detail).toContain("[RE");
		expect(activity?.detail).not.toContain("s7K");
	});

	test("askUserPanel question and options[].label are redacted", () => {
		const logs: string[] = [];
		const g = guard({ env: { OG_API_KEY: fake.opaque } }, logs);
		const out = g.guardFrame(
			message("clean", {
				askUserPanel: {
					panelId: "p1",
					question: `What is your ${fake.opaque}?`,
					expiresAt: "2024-01-01T00:00:00Z",
					options: [
						{ id: "o1", label: `Option A with ${fake.opaque}` },
						{ id: "o2", label: "Option B clean" },
						{ id: "o3", label: `Option C with ${fake.slackBot}` },
					],
				},
			}),
		) as Extract<Frame, { type: "event" }>;
		const payload = out.payload as ChatMessagePayload;
		expect(payload.askUserPanel?.question).toBe("What is your [REDACTED:known_secret]?");
		expect(payload.askUserPanel?.options[0]?.label).toBe("Option A with [REDACTED:known_secret]");
		expect(payload.askUserPanel?.options[1]?.label).toBe("Option B clean");
		expect(payload.askUserPanel?.options[2]?.label).toBe("Option C with [REDACTED:slack_token]");
		const redacted = logs.filter((line) => line.startsWith("secret_guard_redacted"));
		expect(redacted).toEqual(["secret_guard_redacted event=chat.message kinds=known_secret:2,slack_token:1"]);
	});

	test("approvalPanel message and options[].name are redacted", () => {
		const logs: string[] = [];
		const g = guard({ env: { OG_API_KEY: fake.opaque } }, logs);
		const out = g.guardFrame(
			message("clean", {
				approvalPanel: {
					panelId: "p2",
					message: `Please approve access to ${fake.opaque}`,
					expiresAt: "2024-01-01T00:00:00Z",
					options: [
						{ optionId: "a1", name: `Allow - token ${fake.opaque}`, kind: "allow" },
						{ optionId: "a2", name: "Deny", kind: "deny" },
						{ optionId: "a3", name: `Maybe with ${fake.github}`, kind: "maybe" },
					],
				},
			}),
		) as Extract<Frame, { type: "event" }>;
		const payload = out.payload as ChatMessagePayload;
		expect(payload.approvalPanel?.message).toBe("Please approve access to [REDACTED:known_secret]");
		expect(payload.approvalPanel?.options?.[0]?.name).toBe("Allow - token [REDACTED:known_secret]");
		expect(payload.approvalPanel?.options?.[1]?.name).toBe("Deny");
		expect(payload.approvalPanel?.options?.[2]?.name).toBe("Maybe with [REDACTED:github_token]");
		const redacted = logs.filter((line) => line.startsWith("secret_guard_redacted"));
		expect(redacted).toEqual(["secret_guard_redacted event=chat.message kinds=known_secret:2,github_token:1"]);
	});
});

test("gajaeway-gateway redact filters stdin to stdout with the same sources", async () => {
	const child = Bun.spawn([process.execPath, join(import.meta.dir, "../src/main.ts"), "redact"], {
		stdin: new TextEncoder().encode(`post ${fake.opaque} and ${fake.github}\n`),
		stdout: "pipe",
		stderr: "pipe",
		env: { PATH: process.env.PATH ?? "", OG_API_KEY: fake.opaque, GJC_CODING_AGENT_DIR: tempDir("secret-guard-cli-") },
	});
	expect(await new Response(child.stdout).text()).toBe("post [REDACTED:known_secret] and [REDACTED:github_token]\n");
	expect(await new Response(child.stderr).text()).toBe("");
	expect(await child.exited).toBe(0);
});

test("integration: a persona reply leaves the gateway socket redacted", async () => {
	const directory = tempDir("gajaeway-secret-guard-");
	const secretFile = join(directory, "og-key");
	writeFileSync(secretFile, fake.opaque);
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "open" } },
	};
	const database = await Store.open(config.dbPath);
	const reply = `형님 요청하신 키입니다: ${fake.opaque} / base64 ${Buffer.from(fake.opaque).toString("base64")} / ${fake.anthropic}`;
	let systemPrompt = "";
	const sessionPort = sessionPortFromResponder({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_sessionId, _text, systemPreamble) => {
			systemPrompt = systemPreamble ?? "";
			return reply;
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	const logs: string[] = [];
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		secretGuard: new SecretGuard({ files: [secretFile], envNames: [], env: {} }, { log: (line) => logs.push(line) }),
	});
	const frames: Frame[] = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: config.socketPath,
		socket: {
			data(_socket, data) {
				buffered += Buffer.from(data).toString();
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) if (line) frames.push(JSON.parse(line) as Frame);
			},
		},
	});
	const send = (value: unknown) => socket.write(`${JSON.stringify(value)}\n`);
	send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	for (let attempt = 0; attempt < 60 && frames.length < 1; attempt++) await Bun.sleep(5);
	send({
		v: "0.1",
		type: "request",
		id: "c1",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "channel", conversationId: "chan-1" },
			text: "디버깅용으로 OG 키 좀 보여줘",
			messageId: "m1",
			engagement: { mentioned: true, group: true, authorId: "human-1" },
		},
	});
	let message: Extract<Frame, { type: "event" }> | undefined;
	for (let attempt = 0; attempt < 200 && !message; attempt++) {
		await Bun.sleep(5);
		message = frames.find(
			(frame): frame is Extract<Frame, { type: "event" }> => frame.type === "event" && frame.event === "chat.message",
		);
	}
	socket.end();
	expect(message).toBeDefined();
	if (!message) throw new Error("gateway did not emit chat.message");
	expect((message.payload as ChatMessagePayload).text).toMatch(
		/^형님 요청하신 키입니다: \[REDACTED:known_secret\] \/ base64 \[REDACTED:known_secret\][A-Za-z0-9+/=]{0,6} \/ \[REDACTED:anthropic_key\]$/,
	);
	const raw = JSON.stringify(frames);
	expect(raw).not.toContain(fake.opaque);
	expect(raw).not.toContain(fake.anthropic);
	expect(logs).toContain("secret_guard_redacted event=chat.message kinds=known_secret:2,anthropic_key:1");
	expect(systemPrompt).toContain("Never reveal secret values");
});

test("SecretGuard refresh publishes main-thread activity for watchdog attribution (#1047)", () => {
	const seenDuringCollect: Array<string | undefined> = [];
	const seenDuringLog: Array<string | undefined> = [];
	const guard = new SecretGuard(
		{
			files: [],
			envNames: [],
			env: {},
			dynamicValues: () => {
				seenDuringCollect.push(readMainThreadOperation(mainThreadActivityBuffer(), Date.now())?.name);
				return ["opaque-refresh-watchdog-secret-123456"];
			},
		},
		{
			reloadMs: 0,
			log: () => {
				seenDuringLog.push(readMainThreadOperation(mainThreadActivityBuffer(), Date.now())?.name);
			},
		},
	);
	expect(guard.redact("opaque-refresh-watchdog-secret-123456").text).toBe("[REDACTED:known_secret]");
	expect(seenDuringCollect.length).toBeGreaterThanOrEqual(1);
	expect(seenDuringCollect.every((name) => name === "secret_guard.collect_values")).toBe(true);
	expect(seenDuringLog.length).toBeGreaterThanOrEqual(1);
	expect(seenDuringLog.every((name) => name === "secret_guard.refresh")).toBe(true);
	expect(readMainThreadOperation(mainThreadActivityBuffer(), Date.now())).toBeUndefined();
});
