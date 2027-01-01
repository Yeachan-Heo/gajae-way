import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { OriginRef } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../src/config";
import { DeliveryService } from "../src/delivery/delivery";
import { deterministicModelRefusalDeliveryId, deterministicTerminalDeliveryId } from "../src/delivery-identity";
import {
	IDENTICAL_TURN_FAILURE_THRESHOLD,
	PersonaSessionManager,
	TURN_FAILURE_BREAKER_BASE_MS,
} from "../src/orchestrator/persona-session";
import { formatFailureNotice } from "../src/orchestrator/rebind";
import { startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, type ScriptedFailureDetail, ScriptedSessionPort } from "./session-port.fake";

const CHANNEL = { platform: "discord", kind: "channel", conversationId: "chan-1" } as const;
const CHANNEL_KEY = "discord/channel/chan-1";
const LOOPBACK = { platform: "loopback", kind: "loopback", conversationId: "persona" } as const;
const LOOPBACK_KEY = "loopback/loopback/persona";
const AGY_OFFLINE_FAILURE =
	'invalid model selection (--model "gemini-4-neon-high" --effort ""): model gemini-4-neon-high is not recognized as a known model or custom model in settings';
const FAILURE_NOTICE = `[turn failed] This message was not answered. Please send it again in a moment.\n(diagnosis: error: ${AGY_OFFLINE_FAILURE})`;
const PROVIDER_DOWN_OUTCOME = {
	kind: "failed",
	code: "agent_error",
	providerCode: "provider_down",
	phase: "post_start",
	category: "unknown",
	provenance: "agent_failed",
};
const PROVIDER_DOWN_DETAIL: ScriptedFailureDetail = { code: "agent_error", outcome: PROVIDER_DOWN_OUTCOME };
const PROVIDER_UNAVAILABLE_DETAIL: ScriptedFailureDetail = {
	code: "agent_error",
	outcome: { ...PROVIDER_DOWN_OUTCOME, providerCode: "provider_unavailable" },
};
const REFUSAL_DETAIL: ScriptedFailureDetail = {
	code: "agent_error",
	outcome: { ...PROVIDER_DOWN_OUTCOME, providerCode: "untrusted_safety_stop" },
};
const RATE_LIMIT_DETAIL: ScriptedFailureDetail = {
	code: "error",
	outcome: { code: "error", phase: "submission", category: "provider_transport", provenance: "agent_failed" },
};

let directory = "";
let server: { stop(): Promise<void> } | undefined;

afterEach(async () => {
	await server?.stop();
	server = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

async function eventually(predicate: () => boolean, message: string, timeoutMs = 3_000): Promise<void> {
	const startedAt = Date.now();
	while (Date.now() - startedAt < timeoutMs) {
		if (predicate()) return;
		await Bun.sleep(5);
	}
	expect(predicate(), message).toBe(true);
}

test("repeated identical [turn failed] notices coalesce to one ledger row per origin", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-coalesce-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const ledger = new DeliveryService(database);
		// The gateway's failure path: check for a repeat, then prepare.
		const notify = (turnId: string, origin: OriginRef, text: string, deliveryId: string) => {
			const coalesced = ledger.repeatsFailureNotice(origin, text);
			return {
				coalesced,
				payload: coalesced ? undefined : ledger.prepareFailureNotice(turnId, origin, text, deliveryId),
			};
		};
		const first = notify("turn-0", CHANNEL, FAILURE_NOTICE, "gw-t-0");
		expect(first.coalesced).toBe(false);
		expect(first.payload?.deliveryId).toBe("gw-t-0");
		ledger.markInflight("gw-t-0");

		// 30 more messages fail identically while the adapter is offline.
		for (let index = 1; index < 31; index++) {
			const prepared = notify(`turn-${index}`, CHANNEL, FAILURE_NOTICE, `gw-t-${index}`);
			expect(prepared.coalesced).toBe(true);
			expect(prepared.payload).toBeUndefined();
		}
		const notices = () =>
			database.outbox
				.rows()
				.filter((row) => row.origin_key === CHANNEL_KEY && JSON.parse(row.payload_json).text === FAILURE_NOTICE);
		expect(notices()).toHaveLength(1);
		expect(database.outbox.get("gw-t-0")?.state).toBe("inflight");

		// A failed_ambiguous row is still the pending post-reconnect notice.
		ledger.fail("gw-t-0", true, "getaddrinfo ENOTFOUND discord.com");
		expect(database.outbox.get("gw-t-0")?.state).toBe("failed_ambiguous");
		expect(notify("turn-31", CHANNEL, FAILURE_NOTICE, "gw-t-31").coalesced).toBe(true);

		// A confirmed identical notice is rate-limited, but a different fault and another origin still deliver.
		ledger.confirm("gw-t-0");
		expect(notify("turn-32", CHANNEL, FAILURE_NOTICE, "gw-t-32").coalesced).toBe(true);
		const otherFault = notify("turn-33", CHANNEL, "[turn failed] a different cause", "gw-t-33");
		expect(otherFault.coalesced).toBe(false);
		expect(otherFault.payload?.deliveryId).toBe("gw-t-33");
		const otherOrigin = notify(
			"turn-other",
			{ platform: "discord", kind: "channel", conversationId: "chan-2" },
			FAILURE_NOTICE,
			"gw-t-other",
		);
		expect(otherOrigin.coalesced).toBe(false);
		expect(otherOrigin.payload?.deliveryId).toBe("gw-t-other");

		// An ordinary assistant reply that quotes a notice verbatim is not a failure
		// notice: it must not suppress a later identical failure.
		expect(ledger.prepare("turn-quote", CHANNEL, FAILURE_NOTICE, undefined, "gw-quote")?.deliveryId).toBe("gw-quote");
		ledger.confirm("gw-quote");
		const afterQuote = notify("turn-34", CHANNEL, FAILURE_NOTICE, "gw-t-34");
		expect(afterQuote.coalesced).toBe(false);
		expect(afterQuote.payload?.deliveryId).toBe("gw-t-34");
		ledger.confirm("gw-t-34");
		expect(notify("turn-35", CHANNEL, FAILURE_NOTICE, "gw-t-35").coalesced).toBe(true);

		// A successful answer between failures starts a new consecutive run.
		const answer = ledger.prepare("turn-answer", CHANNEL, "Here is my answer", undefined, "gw-answer");
		expect(answer?.deliveryId).toBe("gw-answer");
		ledger.confirm("gw-answer");
		const afterAnswer = notify("turn-36", CHANNEL, FAILURE_NOTICE, "gw-t-36");
		expect(afterAnswer.coalesced).toBe(false);
		expect(afterAnswer.payload?.deliveryId).toBe("gw-t-36");

		// A notice that expired was never seen, so it must not hide the next one.
		ledger.expireStale(0, Date.now() + 1_000);
		expect(database.outbox.get("gw-t-36")?.state).toBe("expired");
		const afterExpiry = notify("turn-37", CHANNEL, FAILURE_NOTICE, "gw-t-37");
		expect(afterExpiry.coalesced).toBe(false);
	} finally {
		database.close();
	}
});

test("base-version failure notices without the marker still coalesce after upgrade", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-legacy-coalesce-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const ledger = new DeliveryService(database);
		const notify = (turnId: string, origin: OriginRef, text: string, deliveryId: string) => {
			const coalesced = ledger.repeatsFailureNotice(origin, text);
			return {
				coalesced,
				payload: coalesced ? undefined : ledger.prepareFailureNotice(turnId, origin, text, deliveryId),
			};
		};

		// A confirmed base-version notice (ordinary prepare, no marker) still suppresses a repeat in the window.
		const confirmedLegacyId = deterministicTerminalDeliveryId(CHANNEL_KEY, "legacy-confirmed-message", 0);
		database.transaction((tx) => {
			database.inbox.enqueue(tx, {
				messageId: "legacy-confirmed-message",
				originKey: CHANNEL_KEY,
				originRefJson: JSON.stringify(CHANNEL),
				body: "message that failed",
				source: "platform",
			});
			database.inbox.bindTurn(tx, {
				messageId: "legacy-confirmed-message",
				originKey: CHANNEL_KEY,
				epoch: 0,
				opRef: "gw-p-legacy-confirmed",
				sessionId: "session-legacy",
			});
			database.inbox.turnComplete(tx, "gw-p-legacy-confirmed", "turn_failed");
		});
		expect(
			ledger.prepare("turn-legacy-confirmed", CHANNEL, FAILURE_NOTICE, undefined, confirmedLegacyId)?.deliveryId,
		).toBe(confirmedLegacyId);
		expect(database.core.metaGet(`failure-notice-delivery:${confirmedLegacyId}`)).toBeUndefined();
		ledger.markInflight(confirmedLegacyId);
		ledger.confirm(confirmedLegacyId);
		const afterConfirmed = notify("turn-after-confirmed", CHANNEL, FAILURE_NOTICE, "gw-t-after-confirmed");
		expect(afterConfirmed.coalesced).toBe(true);
		expect(afterConfirmed.payload).toBeUndefined();

		// An unsettled base-version notice from a prior trigger suppresses a later queue.
		const unsettledOrigin = { platform: "discord", kind: "channel", conversationId: "chan-legacy-unsettled" } as const;
		const unsettledKey = "discord/channel/chan-legacy-unsettled";
		const unsettledLegacyId = deterministicTerminalDeliveryId(unsettledKey, "legacy-pending-message", 0);
		// The gateway stopped before this turn's terminal link was closed.
		database.transaction((tx) => {
			database.inbox.enqueue(tx, {
				messageId: "legacy-pending-message",
				originKey: unsettledKey,
				originRefJson: JSON.stringify(unsettledOrigin),
				body: "message that failed",
				source: "platform",
			});
			database.inbox.bindTurn(tx, {
				messageId: "legacy-pending-message",
				originKey: unsettledKey,
				epoch: 0,
				opRef: "gw-p-legacy-pending",
				sessionId: "session-pending",
			});
		});
		database.core.metaSet(`turn-failed:${unsettledKey}:gw-p-legacy-pending`, new Date().toISOString());
		expect(
			ledger.prepare("turn-legacy-pending", unsettledOrigin, FAILURE_NOTICE, undefined, unsettledLegacyId)?.deliveryId,
		).toBe(unsettledLegacyId);
		ledger.markInflight(unsettledLegacyId);
		expect(notify("turn-after-pending", unsettledOrigin, FAILURE_NOTICE, "gw-t-after-pending").coalesced).toBe(true);
		expect(database.outbox.rows().filter((row) => row.origin_key === unsettledKey)).toHaveLength(1);

		// A stalled turn that had already spoken links its trigger to that interim delivery, not to the notice.
		const interimOrigin = { platform: "discord", kind: "channel", conversationId: "chan-legacy-interim" } as const;
		const interimKey = "discord/channel/chan-legacy-interim";
		const interimLegacyId = deterministicTerminalDeliveryId(interimKey, "legacy-interim-message", 0);
		database.transaction((tx) => {
			database.inbox.enqueue(tx, {
				messageId: "legacy-interim-message",
				originKey: interimKey,
				originRefJson: JSON.stringify(interimOrigin),
				body: "message that stalled",
				source: "platform",
			});
			database.inbox.bindTurn(tx, {
				messageId: "legacy-interim-message",
				originKey: interimKey,
				epoch: 0,
				opRef: "gw-p-legacy-interim",
				sessionId: "session-interim",
			});
			database.inbox.claimTerminal(tx, "gw-p-legacy-interim", 0, "gw-i-legacy-interim");
		});
		ledger.prepare("turn-legacy-interim", interimOrigin, FAILURE_NOTICE, undefined, interimLegacyId);
		expect(notify("turn-after-interim", interimOrigin, FAILURE_NOTICE, "gw-t-after-interim").coalesced).toBe(true);

		// With no trigger row left there is no failure provenance, so the notice is sent.
		const sweptOrigin = { platform: "discord", kind: "channel", conversationId: "chan-legacy-swept" } as const;
		const sweptId = deterministicTerminalDeliveryId("discord/channel/chan-legacy-swept", "swept-message", 0);
		ledger.prepare("turn-legacy-swept", sweptOrigin, FAILURE_NOTICE, undefined, sweptId);
		expect(notify("turn-after-swept", sweptOrigin, FAILURE_NOTICE, "gw-t-after-swept").coalesced).toBe(false);

		// A base-version model-refusal notice carries the deterministic gw-m- delivery id.
		const refusalOrigin = { platform: "discord", kind: "channel", conversationId: "chan-legacy-refusal" } as const;
		const refusalKey = "discord/channel/chan-legacy-refusal";
		const refusalText =
			"[turn failed] model_not_selected: request was not admitted because no model is selected Send /model <id> or /new";
		const legacyRefusalId = deterministicModelRefusalDeliveryId(refusalKey, "legacy-refusal-message");
		expect(
			ledger.prepare("turn-legacy-refusal", refusalOrigin, refusalText, undefined, legacyRefusalId)?.deliveryId,
		).toBe(legacyRefusalId);
		expect(notify("turn-after-refusal", refusalOrigin, refusalText, "gw-m-after").coalesced).toBe(true);

		// An ordinary terminal reply that quotes the notice verbatim is still not failure provenance,
		// even when it uses the trigger's deterministic slot-0 delivery id.
		const quoteOrigin = { platform: "discord", kind: "channel", conversationId: "chan-legacy-quote" } as const;
		const quoteKey = "discord/channel/chan-legacy-quote";
		const quoteDeliveryId = deterministicTerminalDeliveryId(quoteKey, "quote-message", 0);
		database.transaction((tx) => {
			database.inbox.enqueue(tx, {
				messageId: "quote-message",
				originKey: quoteKey,
				originRefJson: JSON.stringify(quoteOrigin),
				body: "quote the failure notice",
				source: "platform",
			});
			database.inbox.bindTurn(tx, {
				messageId: "quote-message",
				originKey: quoteKey,
				epoch: 0,
				opRef: "gw-p-quote-message",
				sessionId: "session-quote",
			});
			database.inbox.claimTerminal(tx, "gw-p-quote-message", 0, quoteDeliveryId);
		});
		expect(ledger.prepare("turn-quote", quoteOrigin, FAILURE_NOTICE, undefined, quoteDeliveryId)?.deliveryId).toBe(
			quoteDeliveryId,
		);
		ledger.confirm(quoteDeliveryId);
		expect(notify("turn-after-quote", quoteOrigin, FAILURE_NOTICE, "gw-t-after-quote").coalesced).toBe(false);
	} finally {
		database.close();
	}
});

test("rate-limit failures with distinct retry deadlines share one breaker fingerprint", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-breaker-ratelimit-"));
	const workspace = join(directory, "workspace");
	await mkdir(workspace, { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	type Timer = { work: () => void; cleared: boolean };
	const timers: Timer[] = [];
	const setTimeoutFn = (work: () => void) => {
		const timer: Timer = { work, cleared: false };
		timers.push(timer);
		return timer;
	};
	const clearTimeoutFn = (timer: unknown) => {
		const found = timers.find((entry) => entry === timer);
		if (found) found.cleared = true;
	};
	const notices: string[] = [];
	const logs: string[] = [];
	let previousTerminalAt = 0;
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-${input.originKey}-${input.epoch}`,
		onSend: async (input, scripted) => {
			port.setFailedTurnEvidence(input.sessionId, "provider_rate_limited", 30_000);
			// Distinct terminal timestamps render distinct retry deadlines on the notice.
			while (Date.now() <= previousTerminalAt) await Bun.sleep(1);
			scripted.fail(input.opRef, "429 rate limited", RATE_LIMIT_DETAIL);
			previousTerminalAt = Date.now();
		},
	});
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "breaker-rate-limit-test",
		repo: workspace,
		now: () => Date.now(),
		setTimeout: setTimeoutFn,
		clearTimeout: clearTimeoutFn,
		log: (line) => logs.push(line),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFailure: ({ error }) => {
				notices.push(formatFailureNotice(error));
			},
		}),
	});
	const enqueue = (index: number): void => {
		expect(
			database.transaction((tx) =>
				database.inbox.enqueue(tx, {
					messageId: `m-${index}`,
					originKey: LOOPBACK_KEY,
					originRefJson: JSON.stringify(LOOPBACK),
					body: `message ${index}`,
					source: "platform",
				}),
			),
		).toBe(true);
	};
	const breakerOpened = () => logs.filter((line) => line.startsWith("turn_failure_breaker_open ")).length;
	try {
		for (let index = 1; index <= IDENTICAL_TURN_FAILURE_THRESHOLD; index++) {
			enqueue(index);
			await manager.notifyInbound(LOOPBACK_KEY);
			await eventually(() => notices.length === index, `rate-limit failure ${index} did not settle`);
		}
		await eventually(() => breakerOpened() === 1, "same-cause rate limits did not open the breaker");
		expect(notices).toHaveLength(IDENTICAL_TURN_FAILURE_THRESHOLD);
		for (const notice of notices)
			expect(notice).toMatch(
				/^\[turn failed\] provider_rate_limited: model provider rate limit reached; retry after \S+$/,
			);
		expect(new Set(notices).size).toBe(IDENTICAL_TURN_FAILURE_THRESHOLD);
		expect(logs.filter((line) => line.includes("reason=provider_rate_limited"))).toHaveLength(
			IDENTICAL_TURN_FAILURE_THRESHOLD,
		);
		expect(logs.find((line) => line.startsWith("turn_failure_breaker_open "))).toContain(
			`consecutive=${IDENTICAL_TURN_FAILURE_THRESHOLD}`,
		);
		expect(port.sends).toHaveLength(IDENTICAL_TURN_FAILURE_THRESHOLD);

		enqueue(IDENTICAL_TURN_FAILURE_THRESHOLD + 1);
		await manager.notifyInbound(LOOPBACK_KEY);
		expect(database.inbox.pendingCount(LOOPBACK_KEY)).toBe(1);
		expect(port.sends).toHaveLength(IDENTICAL_TURN_FAILURE_THRESHOLD);
	} finally {
		await manager.stop();
		database.close();
	}
});

test("identical terminal failures open a dispatch breaker, and success clears it", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-breaker-"));
	const workspace = join(directory, "workspace");
	await mkdir(workspace, { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	const clock = { now: 1_000_000 };
	type Timer = { at: number; work: () => void; cleared: boolean; id: number };
	const timers: Timer[] = [];
	let timerId = 0;
	const setTimeoutFn = (work: () => void, delayMs: number) => {
		const timer: Timer = { id: ++timerId, at: clock.now + delayMs, work, cleared: false };
		timers.push(timer);
		return timer;
	};
	const clearTimeoutFn = (timer: unknown) => {
		const found = timers.find((entry) => entry === timer);
		if (found) found.cleared = true;
	};
	let attempts = 0;
	let failNext = false;
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-${input.originKey}-${input.epoch}`,
		onSend: (input, scripted) => {
			attempts += 1;
			if (attempts <= IDENTICAL_TURN_FAILURE_THRESHOLD || failNext) scripted.fail(input.opRef, AGY_OFFLINE_FAILURE);
			else scripted.complete(input.opRef, "answered");
		},
	});
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const failures: string[] = [];
	const terminals: string[] = [];
	const logs: string[] = [];
	const manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "breaker-test",
		repo: workspace,
		now: () => clock.now,
		setTimeout: setTimeoutFn,
		clearTimeout: clearTimeoutFn,
		log: (line) => logs.push(line),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFailure: ({ error }) => {
				failures.push(formatFailureNotice(error));
			},
			onTerminal: ({ text }) => {
				terminals.push(text);
			},
		}),
	});
	const advance = async (ms: number) => {
		clock.now += ms;
		for (let guard = 0; guard < 20; guard++) {
			const due = timers
				.filter((timer) => !timer.cleared && timer.at <= clock.now)
				.sort((left, right) => left.at - right.at || left.id - right.id);
			const next = due[0];
			if (!next) break;
			next.cleared = true;
			next.work();
			await Bun.sleep(15);
		}
		await Bun.sleep(15);
	};
	const enqueue = (index: number): void => {
		expect(
			database.transaction((tx) =>
				database.inbox.enqueue(tx, {
					messageId: `m-${index}`,
					originKey: LOOPBACK_KEY,
					originRefJson: JSON.stringify(LOOPBACK),
					body: `message ${index}`,
					source: "platform",
				}),
			),
		).toBe(true);
	};
	try {
		for (let index = 1; index <= IDENTICAL_TURN_FAILURE_THRESHOLD; index++) {
			enqueue(index);
			await manager.notifyInbound(LOOPBACK_KEY);
			await eventually(() => failures.length === index, `failure ${index} did not settle`);
		}
		await eventually(
			() => logs.some((line) => line.startsWith("turn_failure_breaker_open ")),
			"identical failures did not open the breaker",
		);
		expect(port.sends).toHaveLength(IDENTICAL_TURN_FAILURE_THRESHOLD);
		enqueue(4);
		enqueue(5);
		await manager.notifyInbound(LOOPBACK_KEY);
		expect(database.inbox.pendingCount(LOOPBACK_KEY)).toBe(2);
		expect(port.sends).toHaveLength(IDENTICAL_TURN_FAILURE_THRESHOLD);
		const breakerLine = logs.find((line) => line.startsWith("turn_failure_breaker_open "));
		expect(breakerLine).toContain(`consecutive=${IDENTICAL_TURN_FAILURE_THRESHOLD}`);
		expect(breakerLine).toContain(`delayMs=${TURN_FAILURE_BREAKER_BASE_MS}`);

		await advance(TURN_FAILURE_BREAKER_BASE_MS - 1);
		expect(port.sends).toHaveLength(IDENTICAL_TURN_FAILURE_THRESHOLD);
		await advance(1);
		await eventually(
			() => terminals.length === 1 && database.inbox.pendingCount(LOOPBACK_KEY) === 0,
			"breaker probe did not clear the queue",
		);
		expect(port.sends).toHaveLength(4);

		// The successful probe cleared the breaker, so the next message dispatches immediately.
		enqueue(6);
		await manager.notifyInbound(LOOPBACK_KEY);
		await eventually(() => terminals.length === 2, "success did not clear the breaker");
		expect(port.sends).toHaveLength(5);

		// An outage that ended while the origin was idle is over: the same failure
		// much later starts a new streak instead of reopening the breaker.
		failNext = true;
		const opened = () => logs.filter((line) => line.startsWith("turn_failure_breaker_open ")).length;
		for (let index = 7; index < 7 + IDENTICAL_TURN_FAILURE_THRESHOLD; index++) {
			enqueue(index);
			await manager.notifyInbound(LOOPBACK_KEY);
			await eventually(() => failures.length === index - 3, `failure ${index} did not settle`);
		}
		await eventually(() => opened() === 2, "a second outage did not open the breaker");
		await advance(60 * 60_000);
		enqueue(10);
		await manager.notifyInbound(LOOPBACK_KEY);
		await eventually(() => failures.length === 7, "the late failure did not settle");
		await Bun.sleep(30);
		expect(opened()).toBe(2);
	} finally {
		await manager.stop();
		database.close();
	}
});

test("breaker remediation cancels its dispatch retry and resumes pending work immediately", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-breaker-remedy-"));
	const workspace = join(directory, "workspace");
	await mkdir(workspace, { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	const clock = { now: 1_000_000 };
	type Timer = { at: number; work: () => void; cleared: boolean; id: number };
	const timers: Timer[] = [];
	let timerId = 0;
	const setTimeoutFn = (work: () => void, delayMs: number) => {
		const timer: Timer = { id: ++timerId, at: clock.now + delayMs, work, cleared: false };
		timers.push(timer);
		return timer;
	};
	const clearTimeoutFn = (timer: unknown) => {
		const found = timers.find((entry) => entry === timer);
		if (found) found.cleared = true;
	};
	let attempts = 0;
	let failNext = false;
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-${input.originKey}-${input.epoch}`,
		onSend: (input, scripted) => {
			attempts += 1;
			if (attempts <= IDENTICAL_TURN_FAILURE_THRESHOLD || failNext) scripted.fail(input.opRef, AGY_OFFLINE_FAILURE);
			else scripted.complete(input.opRef, "answered");
		},
	});
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const failures: string[] = [];
	const terminals: string[] = [];
	const logs: string[] = [];
	const manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "breaker-remedy-test",
		repo: workspace,
		now: () => clock.now,
		setTimeout: setTimeoutFn,
		clearTimeout: clearTimeoutFn,
		log: (line) => logs.push(line),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFailure: ({ error }) => {
				failures.push(formatFailureNotice(error));
			},
			onTerminal: ({ text }) => {
				terminals.push(text);
			},
		}),
	});
	const enqueue = (index: number, receivedAt?: string): void => {
		expect(
			database.transaction((tx) =>
				database.inbox.enqueue(tx, {
					messageId: `m-${index}`,
					originKey: LOOPBACK_KEY,
					originRefJson: JSON.stringify(LOOPBACK),
					body: `message ${index}`,
					source: "platform",
					...(receivedAt === undefined ? {} : { receivedAt }),
				}),
			),
		).toBe(true);
	};
	const breakerOpened = () => logs.filter((line) => line.startsWith("turn_failure_breaker_open ")).length;
	try {
		for (let index = 1; index <= IDENTICAL_TURN_FAILURE_THRESHOLD; index++) {
			enqueue(index);
			await manager.notifyInbound(LOOPBACK_KEY);
			await eventually(() => failures.length === index, `failure ${index} did not settle`);
		}
		await eventually(() => breakerOpened() === 1, "identical failures did not open the breaker");

		// The breaker holds this queued message behind a dispatch retry timer.
		enqueue(100);
		const timersBeforeHold = timers.length;
		await manager.notifyInbound(LOOPBACK_KEY);
		expect(database.inbox.pendingCount(LOOPBACK_KEY)).toBe(1);
		expect(port.sends).toHaveLength(IDENTICAL_TURN_FAILURE_THRESHOLD);
		const modelRemedyTimer = timers
			.slice(timersBeforeHold)
			.find((timer) => !timer.cleared && timer.at === clock.now + TURN_FAILURE_BREAKER_BASE_MS);
		expect(modelRemedyTimer).toBeDefined();

		// A successful /model ends the pause and resumes pending work now, not at the timer.
		await manager.runModelCommand(LOOPBACK_KEY, async (apply) => await apply("provider/model", () => {}));
		await eventually(
			() => terminals.length === 1 && database.inbox.pendingCount(LOOPBACK_KEY) === 0,
			"successful /model did not resume breaker-held work",
		);
		expect(modelRemedyTimer?.cleared).toBe(true);
		expect(port.sends).toHaveLength(IDENTICAL_TURN_FAILURE_THRESHOLD + 1);

		// Open the breaker again, this time queued behind another armed retry timer.
		failNext = true;
		const phaseTwoBase = failures.length;
		for (let index = 200; index < 200 + IDENTICAL_TURN_FAILURE_THRESHOLD; index++) {
			enqueue(index);
			await manager.notifyInbound(LOOPBACK_KEY);
			await eventually(
				() => failures.length === phaseTwoBase + (index - 199),
				`phase two failure ${index} did not settle`,
			);
		}
		await eventually(() => breakerOpened() === 2, "phase two did not reopen the breaker");
		failNext = false;

		enqueue(300, new Date(clock.now).toISOString());
		const timersBeforeNew = timers.length;
		await manager.notifyInbound(LOOPBACK_KEY);
		expect(database.inbox.pendingCount(LOOPBACK_KEY)).toBe(1);
		const newRemedyTimer = timers
			.slice(timersBeforeNew)
			.find((timer) => !timer.cleared && timer.at === clock.now + TURN_FAILURE_BREAKER_BASE_MS);
		expect(newRemedyTimer).toBeDefined();

		// /new ends the pause, cancels the retry timer, and fresh work dispatches immediately.
		await manager.reset(LOOPBACK_KEY, JSON.stringify(LOOPBACK), new Date(clock.now).toISOString());
		expect(newRemedyTimer?.cleared).toBe(true);
		expect(database.inbox.pendingCount(LOOPBACK_KEY)).toBe(0);
		const sendsAfterReset = port.sends.length;
		enqueue(301, new Date(clock.now + 1).toISOString());
		await manager.notifyInbound(LOOPBACK_KEY);
		await eventually(
			() => terminals.length === 2 && database.inbox.pendingCount(LOOPBACK_KEY) === 0,
			"/new did not resume work immediately after clearing the breaker",
		);
		expect(port.sends).toHaveLength(sendsAfterReset + 1);
	} finally {
		await manager.stop();
		database.close();
	}
});

test("an outage burst through the gateway queues one legible failure notice", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-outage-"));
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
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-${input.originKey}-${input.epoch}`,
		onSend: (input, scripted) => scripted.fail(input.opRef, AGY_OFFLINE_FAILURE),
	});
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort: port, onStop: () => database.close() });
	const frames: unknown[] = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: config.socketPath,
		socket: {
			data(_socket, data) {
				buffered += Buffer.from(data).toString();
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) if (line) frames.push(JSON.parse(line));
			},
		},
	});
	try {
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await eventually(() => frames.length >= 1, "gateway did not negotiate");
		const sendMessage = (index: number) =>
			socket.write(
				`${JSON.stringify({
					v: "0.1",
					type: "request",
					id: `burst-${index}`,
					verb: "chat.send",
					params: {
						origin: CHANNEL,
						text: `message ${index}`,
						messageId: `burst-message-${index}`,
						engagement: { mentioned: true, group: true, authorId: "human-1" },
					},
				})}\n`,
			);
		// The outage arrives one message after another: each turn finishes failing
		// before the next one is dispatched.
		for (let index = 0; index < IDENTICAL_TURN_FAILURE_THRESHOLD; index++) {
			sendMessage(index);
			await eventually(
				() => port.sends.length === index + 1 && database.inbox.nonterminalTurns(CHANNEL_KEY).length === 0,
				`outage failure ${index + 1} did not settle`,
			);
		}
		// The breaker now holds the rest of the burst in the inbox instead of
		// failing them one by one and queueing a notice per message.
		for (let index = IDENTICAL_TURN_FAILURE_THRESHOLD; index < 31; index++) sendMessage(index);
		await eventually(
			() => database.inbox.pendingCount(CHANNEL_KEY) === 31 - IDENTICAL_TURN_FAILURE_THRESHOLD,
			"breaker did not hold the remaining outage messages",
		);
		await Bun.sleep(100);
		const failureRows = database.outbox
			.rows()
			.filter((row) => JSON.parse(row.payload_json).text.startsWith("[turn failed]"));
		expect(failureRows).toHaveLength(1);
		expect(failureRows[0]?.origin_key).toBe(CHANNEL_KEY);
		expect(port.sends).toHaveLength(IDENTICAL_TURN_FAILURE_THRESHOLD);
	} finally {
		socket.end();
	}
});

test("request-specific refusals do not trip the origin breaker while transport failures do", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-breaker-refusal-"));
	const workspace = join(directory, "workspace");
	await mkdir(workspace, { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	const clock = { now: 1_000_000 };
	type Timer = { at: number; work: () => void; cleared: boolean; id: number };
	const timers: Timer[] = [];
	let timerId = 0;
	const setTimeoutFn = (work: () => void, delayMs: number) => {
		const timer: Timer = { id: ++timerId, at: clock.now + delayMs, work, cleared: false };
		timers.push(timer);
		return timer;
	};
	const clearTimeoutFn = (timer: unknown) => {
		const found = timers.find((entry) => entry === timer);
		if (found) found.cleared = true;
	};
	// Three same-category refusals first; if they fed the breaker it would open
	// before the three transport failures below ever dispatched.
	const failureKinds: Array<"refusal" | "transport"> = [
		"refusal",
		"refusal",
		"refusal",
		"transport",
		"transport",
		"transport",
		"refusal",
		"transport",
	];
	let sendIndex = 0;
	let port: ScriptedSessionPort;
	port = new ScriptedSessionPort({
		onBind: (input) => `session-${input.originKey}-${input.epoch}`,
		onSend: (input, scripted) => {
			const kind = failureKinds[sendIndex++];
			port.failureEvidence.delete(input.sessionId);
			if (kind === "refusal") {
				port.setFailedTurnEvidence(input.sessionId, "provider_refusal", undefined, "cyber");
				scripted.fail(input.opRef, "Agent run failed after execution started.", REFUSAL_DETAIL);
			} else {
				scripted.fail(input.opRef, AGY_OFFLINE_FAILURE);
			}
		},
	});
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const failures: string[] = [];
	const logs: string[] = [];
	const manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "breaker-refusal-test",
		repo: workspace,
		now: () => clock.now,
		setTimeout: setTimeoutFn,
		clearTimeout: clearTimeoutFn,
		log: (line) => logs.push(line),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFailure: ({ error }) => {
				failures.push(formatFailureNotice(error));
			},
		}),
	});
	const enqueue = (index: number): void => {
		expect(
			database.transaction((tx) =>
				database.inbox.enqueue(tx, {
					messageId: `m-${index}`,
					originKey: LOOPBACK_KEY,
					originRefJson: JSON.stringify(LOOPBACK),
					body: `message ${index}`,
					source: "platform",
				}),
			),
		).toBe(true);
	};
	const breakerOpened = () => logs.filter((line) => line.startsWith("turn_failure_breaker_open ")).length;
	try {
		for (let index = 1; index <= 3; index++) {
			enqueue(index);
			await manager.notifyInbound(LOOPBACK_KEY);
			await eventually(() => failures.length === index, `refusal ${index} did not settle`);
		}
		expect(breakerOpened()).toBe(0);
		expect(port.sends).toHaveLength(3);
		for (let index = 4; index <= 6; index++) {
			enqueue(index);
			await manager.notifyInbound(LOOPBACK_KEY);
			await eventually(() => failures.length === index, `transport failure ${index} did not settle`);
		}
		await eventually(() => breakerOpened() === 1, "transport failures did not open the breaker");
		expect(port.sends).toHaveLength(6);
		expect(logs.find((line) => line.startsWith("turn_failure_breaker_open "))).toContain(
			`consecutive=${IDENTICAL_TURN_FAILURE_THRESHOLD}`,
		);
		enqueue(7);
		await manager.notifyInbound(LOOPBACK_KEY);
		expect(database.inbox.pendingCount(LOOPBACK_KEY)).toBe(1);
		expect(port.sends).toHaveLength(6);

		// The probe is refused: the upstream answered, so the outage streak is over
		// and one later transport failure does not hold the origin again.
		clock.now += TURN_FAILURE_BREAKER_BASE_MS;
		for (const timer of timers.filter((entry) => !entry.cleared && entry.at <= clock.now)) {
			timer.cleared = true;
			timer.work();
		}
		await eventually(() => failures.length === 7, "refused probe did not settle");
		enqueue(8);
		await manager.notifyInbound(LOOPBACK_KEY);
		await eventually(() => failures.length === 8, "transport failure after the refusal did not settle");
		await Bun.sleep(30);
		expect(breakerOpened()).toBe(1);
	} finally {
		await manager.stop();
		database.close();
	}
});

test("the breaker fingerprint distinguishes provider causes behind the same generic code", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-breaker-provider-code-"));
	const workspace = join(directory, "workspace");
	await mkdir(workspace, { recursive: true });
	const database = await Store.open(join(directory, "gateway.db"));
	const clock = { now: 1_000_001 };
	type Timer = { at: number; work: () => void; cleared: boolean; id: number };
	const timers: Timer[] = [];
	let timerId = 0;
	const setTimeoutFn = (work: () => void, delayMs: number) => {
		const timer: Timer = { id: ++timerId, at: clock.now + delayMs, work, cleared: false };
		timers.push(timer);
		return timer;
	};
	const clearTimeoutFn = (timer: unknown) => {
		const found = timers.find((entry) => entry === timer);
		if (found) found.cleared = true;
	};
	const details: ScriptedFailureDetail[] = [
		PROVIDER_DOWN_DETAIL,
		PROVIDER_DOWN_DETAIL,
		PROVIDER_UNAVAILABLE_DETAIL,
		PROVIDER_UNAVAILABLE_DETAIL,
		PROVIDER_UNAVAILABLE_DETAIL,
	];
	let sendIndex = 0;
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-${input.originKey}-${input.epoch}`,
		onSend: (input, scripted) =>
			scripted.fail(
				input.opRef,
				"Agent run failed after execution started.",
				details[sendIndex++] ?? PROVIDER_UNAVAILABLE_DETAIL,
			),
	});
	attachTestBrokerOwnership(database, port, join(directory, "agent"));
	const failures: string[] = [];
	const logs: string[] = [];
	const manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "breaker-provider-code-test",
		repo: workspace,
		now: () => clock.now,
		setTimeout: setTimeoutFn,
		clearTimeout: clearTimeoutFn,
		log: (line) => logs.push(line),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFailure: ({ error }) => {
				failures.push(formatFailureNotice(error));
			},
		}),
	});
	const enqueue = (index: number): void => {
		expect(
			database.transaction((tx) =>
				database.inbox.enqueue(tx, {
					messageId: `m-${index}`,
					originKey: LOOPBACK_KEY,
					originRefJson: JSON.stringify(LOOPBACK),
					body: `message ${index}`,
					source: "platform",
				}),
			),
		).toBe(true);
	};
	const breakerOpened = () => logs.filter((line) => line.startsWith("turn_failure_breaker_open ")).length;
	try {
		for (let index = 1; index <= 4; index++) {
			enqueue(index);
			await manager.notifyInbound(LOOPBACK_KEY);
			await eventually(() => failures.length === index, `failure ${index} did not settle`);
		}
		// The short notices are identical even though the provider cause changed.
		expect(failures[2]).toBe(failures[0]);
		expect(failures[3]).toBe(failures[0]);
		expect(breakerOpened()).toBe(0);
		expect(port.sends).toHaveLength(4);

		enqueue(5);
		await manager.notifyInbound(LOOPBACK_KEY);
		await eventually(() => failures.length === 5, "failure 5 did not settle");
		await eventually(() => breakerOpened() === 1, "three identical provider causes did not open the breaker");
		expect(port.sends).toHaveLength(5);
		enqueue(6);
		await manager.notifyInbound(LOOPBACK_KEY);
		expect(database.inbox.pendingCount(LOOPBACK_KEY)).toBe(1);
		expect(port.sends).toHaveLength(5);
	} finally {
		await manager.stop();
		database.close();
	}
});
