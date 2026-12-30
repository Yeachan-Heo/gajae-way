import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type OriginRef, originKey } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { MonitorRegistry } from "../src/monitors/registry";
import { AccountAlerter, accountProblem } from "../src/ops/account-alert";
import { GjcRuntimeError } from "../src/orchestrator/rebind";
import { type SessionPort, SessionTerminalError } from "../src/orchestrator/session-port";
import { LocalizationResolver } from "../src/server/localization";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

const OWNER: OriginRef = { platform: "discord", kind: "dm", conversationId: "dm-1", peerId: "boss" };
const OWNER_KEY = originKey(OWNER);
const MINUTE = 60_000;
const failure = (detail: ConstructorParameters<typeof GjcRuntimeError>[1]) => new GjcRuntimeError("failed", detail);
const SIGN_IN = failure({ code: "agent_error", providerCode: "token_expired" });

let directory = "";
let database: Store | undefined;
let server: GatewayServer | undefined;

afterEach(async () => {
	if (server) await server.stop();
	else database?.close();
	server = undefined;
	database = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

async function openStore(): Promise<Store> {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-account-alert-"));
	database = await Store.open(join(directory, "gateway.db"));
	return database;
}

async function alerter(options: { owner?: OriginRef | null; locale?: "en" | "ko" } = {}) {
	const store = await openStore();
	const sent: string[] = [];
	const clock = { now: Date.parse("2026-12-29T00:00:00Z") };
	const localization = new LocalizationResolver();
	const create = () =>
		new AccountAlerter({
			database: store,
			owner: () => (options.owner === null ? undefined : (options.owner ?? OWNER)),
			locale: () => options.locale ?? "en",
			render: (id, locale, vars) => localization.renderForLocale(id, locale, vars),
			deliver: (origin, text) => {
				sent.push(text);
				return { turnId: "t", origin, role: "assistant", text, final: true };
			},
			now: () => clock.now,
			log: () => {},
		});
	return { create, sent, clock };
}

test("only failures the owner has to act on count as an account problem", () => {
	const now = Date.parse("2026-12-29T00:00:00Z");
	const kind = (detail: ConstructorParameters<typeof GjcRuntimeError>[1]) => accountProblem(failure(detail), now)?.kind;
	expect(kind({ code: "provider_auth_failed" })).toBe("sign_in");
	expect(kind({ code: "agent_error", providerCode: "invalid_api_key" })).toBe("sign_in");
	expect(kind({ code: "provider_quota_exhausted" })).toBe("limit");
	expect(kind({ code: "agent_error", providerCode: "insufficient_quota" })).toBe("limit");
	expect(kind({ code: "provider_rate_limited", retryAt: "2026-12-29T02:00:00Z" })).toBe("limit");
	// A short wait, an overload, and a refusal pass or are about the request, not the account.
	expect(kind({ code: "provider_rate_limited", retryAt: "2026-12-29T00:01:00Z" })).toBeUndefined();
	expect(
		kind({ code: "provider_rate_limited", providerCode: "usage_limit_reached", retryAt: "2026-12-29T00:01:00Z" }),
	).toBeUndefined();
	expect(kind({ code: "provider_rate_limited" })).toBeUndefined();
	// A usage limit without a reset time, or one still far away, is actionable.
	expect(kind({ code: "provider_rate_limited", providerCode: "usage_limit_reached" })).toBe("limit");
	expect(
		accountProblem(
			failure({ code: "provider_rate_limited", providerCode: "usage_limit_reached", retryAt: "2026-12-29T00:15:00Z" }),
			now,
		),
	).toEqual({ kind: "limit", retryAt: "2026-12-29T00:15:00Z" });
	expect(kind({ code: "agent_error", providerCode: "overloaded_error" })).toBeUndefined();
	expect(kind({ code: "provider_refusal" })).toBeUndefined();
	expect(accountProblem(new Error("token_expired"), now)).toBeUndefined();
});

test("one incident is one message, across conversations and gateway restarts, plus one when it works again", async () => {
	const { create, sent } = await alerter();
	create().failed(SIGN_IN, "slack/channel/A");
	create().failed(SIGN_IN, "slack/channel/B");
	expect(sent).toHaveLength(1);
	expect(sent[0]).toContain("gajaeway login");
	create().succeeded();
	create().succeeded();
	expect(sent).toHaveLength(2);
	expect(sent[1]).toContain("works again");
});

test("alternating failure and success does not flood the owner; an unresolved incident is repeated daily", async () => {
	const { create, sent, clock } = await alerter();
	const alerts = create();
	alerts.failed(SIGN_IN, "slack/channel/A");
	alerts.succeeded();
	for (let round = 0; round < 5; round++) {
		clock.now += MINUTE;
		alerts.failed(SIGN_IN, "slack/channel/A");
		alerts.succeeded();
	}
	expect(sent).toHaveLength(2);
	clock.now += 61 * MINUTE;
	alerts.failed(SIGN_IN, "slack/channel/A");
	expect(sent).toHaveLength(3);
	clock.now += 23 * 60 * MINUTE;
	alerts.failed(SIGN_IN, "slack/channel/A");
	expect(sent).toHaveLength(3);
	clock.now += 2 * 60 * MINUTE;
	alerts.failed(SIGN_IN, "slack/channel/A");
	expect(sent).toHaveLength(4);
});

test("alternating kinds share the repeat and reopen limits, and recovery is one message", async () => {
	const { create, sent, clock } = await alerter();
	const LIMIT = failure({ code: "provider_quota_exhausted" });
	// Each genuinely different kind gets its first alert, through separate instances
	// sharing the store so the state survives a restart.
	create().failed(SIGN_IN, "slack/channel/A");
	create().failed(LIMIT, "slack/channel/B");
	expect(sent).toHaveLength(2);
	// Alternating between them inside an open incident neither reopens nor repeats.
	for (let round = 0; round < 5; round++) {
		clock.now += MINUTE;
		create().failed(SIGN_IN, "slack/channel/A");
		create().failed(LIMIT, "slack/channel/B");
	}
	expect(sent).toHaveLength(2);
	// The incident repeats once each kind is due again.
	clock.now += 23 * 60 * MINUTE;
	create().failed(SIGN_IN, "slack/channel/A");
	expect(sent).toHaveLength(2);
	clock.now += 2 * 60 * MINUTE;
	create().failed(SIGN_IN, "slack/channel/A");
	create().failed(LIMIT, "slack/channel/B");
	expect(sent).toHaveLength(4);
	// A recovery clears both kinds with one message.
	create().succeeded();
	expect(sent).toHaveLength(5);
	expect(sent[4]).toContain("works again");
	// Neither kind reopens within an hour of the last alert.
	clock.now += 10 * MINUTE;
	create().failed(SIGN_IN, "slack/channel/A");
	create().failed(LIMIT, "slack/channel/B");
	expect(sent).toHaveLength(5);
});

test("a limit names its reset time in the owner's language", async () => {
	const { create, sent } = await alerter({ locale: "ko" });
	create().failed(failure({ code: "provider_rate_limited", retryAt: "2026-12-29T05:00:00Z" }), "slack/channel/A");
	expect(sent[0]).toContain("사용 한도");
	expect(sent[0]).toMatch(/2026.*쯤 풀릴 예정입니다/);
	expect(sent[0]).not.toContain("{");
});

test("the owner's own conversation is not told twice, and no owner keeps the incident unsent", async () => {
	const { create, sent } = await alerter();
	create().failed(SIGN_IN, OWNER_KEY);
	expect(sent).toEqual([]);
	create().failed(SIGN_IN, "slack/channel/A");
	expect(sent).toHaveLength(1);
	database?.close();
	await rm(directory, { recursive: true, force: true });
	const unowned = await alerter({ owner: null });
	unowned.create().failed(SIGN_IN, "slack/channel/A");
	expect(unowned.sent).toEqual([]);
});

async function gateway(port: ScriptedSessionPort) {
	const store = await openStore();
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "open" } },
		ownerTarget: { origin: OWNER },
	};
	attachTestBrokerOwnership(store, port, join(directory, "agent"));
	const monitor = new MonitorRegistry(store).add({
		name: "workday",
		trigger: { kind: "cron", schedule: "0 0 1 1 *" },
		eventTypes: ["workday"],
		publication: { kind: "none" },
	});
	server = await startUnixServer({ config, database: store, sessionPort: port, onStop: () => store.close() });
	const socket = await Bun.connect({ unix: config.socketPath, socket: { data() {} } });
	const send = (value: unknown) => socket.write(`${JSON.stringify(value)}\n`);
	send({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } });
	const request = (id: string, verb: string, params: unknown) => send({ v: "0.1", type: "request", id, verb, params });
	return {
		say: (id: string) =>
			request(id, "chat.send", {
				origin: { platform: "discord", kind: "channel", conversationId: "chan-1" },
				text: "summarize the thread",
				messageId: `m-${id}`,
				engagement: { mentioned: true, group: true, authorId: "human-1" },
			}),
		fire: (id: string) => request(id, "monitor.test", { monitorId: monitor.monitorId }),
		ownerTexts: () =>
			store.outbox
				.rows()
				.filter((row) => row.origin_key === OWNER_KEY)
				.map((row) => JSON.parse(row.payload_json).text as string),
	};
}

async function eventually(predicate: () => boolean, message: string): Promise<void> {
	for (let attempt = 0; attempt < 400 && !predicate(); attempt++) await Bun.sleep(5);
	expect(predicate(), message).toBe(true);
}

const scripted = () =>
	new ScriptedSessionPort({ onBind: (input) => `session-${input.originKey.replaceAll("/", "-")}-${input.epoch}` });

test("a refused sign-in in a channel reaches the owner's DM, and so does the recovery", async () => {
	const port = scripted();
	const { say, ownerTexts } = await gateway(port);
	say("one");
	await eventually(() => port.sends.length === 1, "turn was not sent");
	const first = port.sends[0];
	if (!first) throw new Error("missing send");
	// Anthropic names no provider code here: the saved HTTP 401 is the only evidence.
	port.setFailedTurnEvidence(first.sessionId, "provider_auth_failed");
	port.fail(first.opRef, "Agent run failed after execution started.", {
		code: "agent_error",
		outcome: { kind: "failed", phase: "post_start", category: "provider_transport", provenance: "agent_failed" },
	});
	await eventually(() => ownerTexts().length === 1, "owner was not told");
	expect(ownerTexts()[0]).toContain("sign-in was refused");
	expect(port.sends).toHaveLength(1);

	say("two");
	await eventually(() => port.sends.length === 2, "second turn was not sent");
	port.complete(port.sends[1]?.opRef ?? "", "Here is the summary.");
	await eventually(() => ownerTexts().length === 2, "owner was not told about the recovery");
	expect(ownerTexts()[1]).toContain("works again");
});

test("the persona's own working time reports an account failure too, when nobody is talking to it", async () => {
	const port = scripted();
	const { fire, ownerTexts } = await gateway(port);
	const request = port.request.bind(port);
	port.request = async (input) => {
		port.seedOperation(input.opRef, input.sessionId, "failed");
		port.setFailedTurnEvidence(input.sessionId, "provider_auth_failed");
		const now = Date.now();
		throw new SessionTerminalError({
			operationRef: input.opRef,
			status: { status: "failed", startedAt: now - 10, terminalAt: now, error: { code: "agent_error", message: "x" } },
		} as unknown as Awaited<ReturnType<SessionPort["status"]>>);
	};
	fire("tick");
	await eventually(() => ownerTexts().length === 1, "owner was not told");
	expect(ownerTexts()[0]).toContain("sign-in was refused");
	port.request = request;
});
