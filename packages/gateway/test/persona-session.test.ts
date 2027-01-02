import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { originKey, type PromptImage } from "@gajae-gateway/protocol";
import { GjcCliError } from "@gajae-gateway/subsession";
import type { GjcModelSelection } from "../src/config";
import {
	AGENT_RUN_GRACE_MS,
	AGENT_RUN_MAX_MS,
	COMPACTION_HOLD_ESCALATED,
	COMPACTION_UNRESOLVED_ATTEMPTS,
	deterministicBindHoldDeliveryId,
	freshTurnAttempt,
	PERSONA_COMPACTION_TOKENS,
	PERSONA_PREAMBLE_REFRESH_SENDS,
	type PersonaFailureInput,
	PersonaSessionManager,
	personaTurnOpRef,
	resetFailedTurn,
	retryInboundTurn,
	STALLED_TURN_TERMINAL_TIMEOUT_MS,
	TERMINAL_TEXT_LATE_DEADLINE_MS,
	TERMINAL_TEXT_LOST,
	TERMINAL_TEXT_PENDING,
	UNRESOLVED_HOLD_ESCALATED,
} from "../src/orchestrator/persona-session";
import { formatFailureNotice } from "../src/orchestrator/rebind";
import {
	BrokerSessionPort,
	ModelNotSelectedError,
	type SessionBindInput,
	type SessionCompactionInput,
	type SessionCompactionResult,
	type SessionCompactionStatus,
	type SessionContextUsage,
} from "../src/orchestrator/session-port";
import {
	MAX_RELAY_REQUEST_FRAME_BYTES,
	RelayClosedError,
	RelayPayloadTooLargeError,
	serializeRelayRequestFrame,
	type TailAttachInput,
	type TailFrame,
	type TailHandle,
	TailRunner,
} from "../src/orchestrator/tail-runner";
import { KO_CATALOG } from "../src/server/localization";
import { BrokerAuthorityError, Store } from "../src/store";
import { BROKER_PROMPT_BUSY_REFUSAL } from "../src/store/groups/bindings";
import { inboxReconciliationKey, terminalDeliveryIds } from "../src/store/groups/inbox";
import { attachTestBrokerOwnership, ScriptedSessionPort, scriptedRelay, steerRefused } from "./session-port.fake";

let home = "";
let database: Store | undefined;
let manager: PersonaSessionManager | undefined;
let latestOpRef = "";

afterEach(async () => {
	await manager?.stop();
	database?.close();
	manager = undefined;
	database = undefined;
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
	latestOpRef = "";
});

const ORIGIN = { platform: "loopback", kind: "loopback", conversationId: "persona" } as const;
const KEY = "loopback/loopback/persona";

async function establishStoredSession(port: ScriptedSessionPort, messageId: string) {
	enqueue(messageId, "seed turn");
	await manager!.notifyInbound(KEY);
	const stored = port.sends.at(-1)!;
	port.complete(stored.opRef, "seed answer");
	await manager!.tick(KEY);
	await eventually(
		() => database!.inbox.turnRow(stored.opRef)?.turn_state === "done",
		"seed turn did not settle before the stored session was exercised",
	);
	return stored;
}

function trackRecoveryCalls(): () => number {
	let calls = 0;
	const recover = manager!.recover.bind(manager!);
	Object.defineProperty(manager, "recover", {
		value: async () => {
			calls++;
			await recover();
		},
	});
	return () => calls;
}

async function eventually(predicate: () => boolean, message: string): Promise<void> {
	for (let attempt = 0; attempt < 200; attempt++) {
		if (predicate()) return;
		await Bun.sleep(5);
	}
	expect(predicate(), message).toBe(true);
}

function enqueue(messageId: string, body: string, source: "platform" | "lane_report" = "platform"): void {
	const accepted = database?.transaction((tx) =>
		database?.inbox.enqueue(tx, {
			messageId,
			originKey: KEY,
			originRefJson: JSON.stringify(ORIGIN),
			body,
			source,
		}),
	);
	expect(accepted).toBe(true);
}

const fixtureBindings = new WeakMap<ScriptedSessionPort, Pick<ScriptedSessionPort, "bind" | "resume">>();

/** Reattach reopened databases without retaining wrappers over a closed database. */
function registerFixtureBindings(port: ScriptedSessionPort): void {
	const original = fixtureBindings.get(port) ?? { bind: port.bind.bind(port), resume: port.resume.bind(port) };
	fixtureBindings.set(port, original);
	port.bind = original.bind;
	port.resume = original.resume;
	attachTestBrokerOwnership(database!, port, join(home, "agent"));
}

async function harness(
	port: ScriptedSessionPort,
	hooks: {
		terminal?: (text: string, alreadyPosted?: boolean) => unknown;
		retired?: () => void;
		released?: (opRef: string) => void;
		failure?: (message: string, forceFailureNotice?: boolean) => void;
		failureError?: (error: Error) => void;
		modelRefusal?: (input: PersonaFailureInput) => void;
		effectiveModel?: GjcModelSelection;
		imagesFor?: (triggerMessageId: string) => readonly PromptImage[] | undefined;
		onFrame?: (frame: TailFrame) => boolean | void;
		contextMessageIds?: readonly string[];
	} = {},
	log?: (line: string, level?: string) => void,
	extra: {
		brokerGeneration?: () => number;
		submissionRetryDelayMs?: number;
		onSloEvent?: (code: "persona_bind_failed", at: number) => void;
		onBindFailure?: (input: { originKey: string; detail: string; at: number }) => void;
		onSessionReady?: (input: { originKey: string; at: number }) => void;
		maxLiveHosts?: number;
		hostIdleRetireMs?: number;
		setTimeout?: (work: () => void, delayMs: number) => unknown;
		clearTimeout?: (timer: unknown) => void;
		now?: () => number;
		onBindHold?: ConstructorParameters<typeof PersonaSessionManager>[0]["onBindHold"];
	} = {},
) {
	home = await mkdtemp(join(tmpdir(), "gajaeway-persona-session-"));
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		submissionRetryDelayMs: 1,
		...(log ? { log } : {}),
		...extra,
		onTurnStart: ({ trigger, turn }) => {
			latestOpRef = turn.opRef;
			const images = hooks.imagesFor?.(trigger.message_id);
			return {
				text: trigger.body,
				...(hooks.effectiveModel ? { effectiveModel: hooks.effectiveModel } : {}),
				...(images ? { images } : {}),
				...(hooks.contextMessageIds ? { contextMessageIds: new Set(hooks.contextMessageIds) } : {}),
				...(hooks.onFrame ? { onFrame: (input) => hooks.onFrame?.(input.frame) } : {}),
				onTerminal: ({ text, alreadyPosted }) => hooks.terminal?.(text, alreadyPosted),
				onFailure: ({ error, forceFailureNotice }) => {
					hooks.failure?.(error.message, forceFailureNotice);
					hooks.failureError?.(error);
				},
				...(hooks.modelRefusal ? { onModelRefusal: hooks.modelRefusal } : {}),
				onRetired: () => hooks.retired?.(),
				onReleased: ({ turn: released }) => hooks.released?.(released.opRef),
			};
		},
	});
}

/** Settles one inbound whose every send fails; returns the final (retried) send. */
async function settleFailedInbound(port: ScriptedSessionPort, messageId: string) {
	enqueue(messageId, messageId);
	const activeManager = manager;
	const activeDatabase = database;
	if (!activeManager || !activeDatabase) throw new Error("test harness did not initialize");
	await activeManager.notifyInbound(KEY);
	const sendsFor = () => port.sends.filter((send) => send.text === messageId);
	await eventually(() => {
		const last = sendsFor().at(-1);
		return (
			last !== undefined &&
			activeDatabase.inbox.turnRow(last.opRef)?.turn_state === "done" &&
			activeManager.state(KEY) === "idle"
		);
	}, `failed turn ${messageId} did not settle`);
	return sendsFor().at(-1)!;
}

function seedPersonaPrompt(
	send: { sessionId: string; opRef: string },
	result: "busy" | "pending" | "accepted" = "busy",
) {
	const store = database!;
	const authority = store.bindings.authority!;
	const scope = JSON.stringify([send.sessionId, send.opRef]);
	store.transaction((tx) => {
		store.bindings.beginBrokerOperation(tx, authority, {
			operation: "turn.prompt",
			scope,
			operationRef: send.opRef,
			requestJson: "{}",
		});
		if (result !== "pending")
			store.bindings.completeBrokerOperation(
				tx,
				authority,
				"turn.prompt",
				scope,
				send.opRef,
				JSON.stringify(result === "busy" ? BROKER_PROMPT_BUSY_REFUSAL : { operationRef: send.opRef }),
			);
	});
	return () => store.bindings.brokerOperation(authority, "turn.prompt", scope);
}

test("retryInboundTurn removes only the abandoned persona busy proof and rolls it back with its owner", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("retry-busy-proof", "retry this turn");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	const proof = seedPersonaPrompt(first);
	const before = database!.inbox.turnRow(first.opRef);
	expect(() =>
		database!.transaction((tx) => {
			expect(retryInboundTurn(database!, tx, first.opRef)).toBe(1);
			expect(proof()).toBeUndefined();
			throw new Error("rollback busy release");
		}),
	).toThrow("rollback busy release");
	expect(database!.inbox.turnRow(first.opRef)).toEqual(before);
	expect(proof()).toMatchObject({ state: "complete", resultJson: JSON.stringify(BROKER_PROMPT_BUSY_REFUSAL) });
	expect(database!.transaction((tx) => retryInboundTurn(database!, tx, first.opRef))).toBe(1);
	expect(database!.inbox.pendingOldest(KEY)).toMatchObject({ turn_state: null, bound_session_id: null });
	expect(proof()).toBeUndefined();
});

for (const result of ["busy", "pending", "accepted"] as const)
	test(`persona terminal completion releases only normalized busy proof (${result})`, async () => {
		const port = new ScriptedSessionPort();
		await harness(port);
		enqueue(`terminal-proof-${result}`, "finish this turn");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		const proof = seedPersonaPrompt(first, result);
		await manager!.tick(KEY);
		expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
		expect(proof()).toBeDefined();
		port.complete(first.opRef, "finished");
		await manager!.tick(KEY);
		await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "terminal did not settle");
		if (result === "busy") expect(proof()).toBeUndefined();
		else expect(proof()).toMatchObject({ state: result === "pending" ? "pending" : "complete" });
	});

test("standalone persona retry uses the owned binding repo rather than the manager repo", async () => {
	await harness(new ScriptedSessionPort());
	const store = database!;
	const sessionId = "standalone-owned-session";
	const opRef = "standalone-owned-ref";
	store.transaction((tx) =>
		store.bindings.recordOwnedBinding(tx, {
			authority: store.bindings.authority!,
			sessionId,
			originKey: KEY,
			epoch: 0,
			repo: join(home, "different-owned-repo"),
		}),
	);
	enqueue("standalone-retry", "standalone owned repo");
	store.transaction((tx) =>
		store.inbox.bindTurn(tx, { messageId: "standalone-retry", originKey: KEY, epoch: 0, opRef, sessionId }),
	);
	const proof = seedPersonaPrompt({ sessionId, opRef });
	expect(store.transaction((tx) => retryInboundTurn(store, tx, opRef))).toBe(1);
	expect(proof()).toBeUndefined();
});

for (const mismatch of ["session", "origin", "epoch", "ref", "authority"] as const)
	test(`persona retry retains busy proof with mismatched ${mismatch}`, async () => {
		const port = new ScriptedSessionPort();
		await harness(port);
		enqueue(`mismatch-${mismatch}`, "retry without deleting unrelated proof");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		const authority = database!.bindings.authority!;
		const proof = seedPersonaPrompt({
			sessionId: mismatch === "session" ? "unrelated-session" : first.sessionId,
			opRef: mismatch === "ref" ? "unrelated-ref" : first.opRef,
		});
		if (mismatch === "origin" || mismatch === "epoch") {
			database!.transaction((tx) => {
				database!.inbox.turnRequeue(tx, first.opRef);
				if (mismatch === "epoch") database!.bindings.rotateEpoch(tx, KEY);
				if (mismatch === "origin")
					database!.inbox.enqueue(tx, {
						messageId: "other-origin-trigger",
						originKey: "loopback/loopback/other",
						originRefJson: JSON.stringify({ ...ORIGIN, conversationId: "other" }),
						body: "unrelated origin",
					});
				database!.inbox.bindTurn(tx, {
					messageId: mismatch === "origin" ? "other-origin-trigger" : `mismatch-${mismatch}`,
					originKey: mismatch === "origin" ? "loopback/loopback/other" : KEY,
					epoch: mismatch === "epoch" ? 1 : 0,
					opRef: first.opRef,
					sessionId: first.sessionId,
				});
			});
		}
		if (mismatch === "authority")
			database!.transaction((tx) =>
				database!.bindings.setAuthority(tx, { ...authority, identity: "revoked-persona-owner" }),
			);
		try {
			database!.transaction((tx) => retryInboundTurn(database!, tx, first.opRef));
			expect(proof()).toBeDefined();
		} finally {
			if (mismatch === "authority") database!.transaction((tx) => database!.bindings.setAuthority(tx, authority));
		}
	});

test("ambiguous busy send retains its identity and proof despite an unobserved transcript answer", async () => {
	class BusySendPort extends ScriptedSessionPort {
		queueEmptyReads = 0;

		async queueEmpty(): Promise<boolean> {
			this.queueEmptyReads++;
			return true;
		}

		override async send(input: Parameters<ScriptedSessionPort["send"]>[0]): ReturnType<ScriptedSessionPort["send"]> {
			this.sendAttempts.push(input);
			input.beforeWrite?.();
			seedPersonaPrompt(input);
			throw new GjcCliError("busy", 0, "", { code: "busy", message: "busy" });
		}
	}
	const port = new BusySendPort();
	await harness(port);
	enqueue("bound-busy-proof", "do not abandon an unresolved send");
	await manager!.notifyInbound(KEY);
	const first = port.sendAttempts[0]!;
	const authority = database!.bindings.authority!;
	const proof = () =>
		database!.bindings.brokerOperation(authority, "turn.prompt", JSON.stringify([first.sessionId, first.opRef]));
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("bound");
	expect(proof()).toBeDefined();
	port.setActivity(first.sessionId, "idle");
	port.appendAssistant(first.sessionId, "recovered transcript answer");
	await manager!.tick(KEY);
	expect(port.queueEmptyReads).toBe(0);
	expect(database!.inbox.turnRow(first.opRef)).toMatchObject({
		state: "pending",
		turn_state: "bound",
		turn_op_ref: first.opRef,
		bound_session_id: first.sessionId,
		turn_epoch: 0,
	});
	expect(proof()).toBeDefined();
	expect(port.sendAttempts).toHaveLength(1);
});

test("persona terminal failed completion CAS retains its busy proof", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("failed-completion-cas", "hold on failed CAS");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	const proof = seedPersonaPrompt(first);
	const complete = database!.inbox.turnComplete.bind(database!.inbox);
	let attempts = 0;
	database!.inbox.turnComplete = () => {
		attempts++;
		return 0;
	};
	try {
		port.complete(first.opRef, "finished but not committed");
		await manager!.tick(KEY);
		await eventually(() => attempts > 0, "terminal completion CAS was not attempted");
		expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
		expect(proof()).toBeDefined();
	} finally {
		database!.inbox.turnComplete = complete;
	}
});

test("persona failure completion releases its abandoned busy proof", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("failed-busy-proof", "fail this turn");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	const proof = seedPersonaPrompt(first);
	port.fail(first.opRef, "terminal failure");
	await manager!.tick(KEY);
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "failure did not settle");
	expect(proof()).toBeUndefined();
});

test("persona bind failures are emitted to the SLO recorder", async () => {
	const failures: Array<{ code: string; at: number }> = [];
	const readinessFailures: Array<{ originKey: string; detail: string; at: number }> = [];
	const port = new ScriptedSessionPort({
		onBind: () => {
			throw new Error("broker unavailable");
		},
	});
	await harness(port, {}, undefined, {
		onSloEvent: (code, at) => failures.push({ code, at }),
		onBindFailure: (input) => readinessFailures.push(input),
	});
	enqueue("bind-failure", "exercise the failed bind path");
	await manager!.notifyInbound(KEY);
	await eventually(() => failures.length > 0, "bind failure did not reach the SLO recorder");
	expect(failures[0]?.code).toBe("persona_bind_failed");
	expect(Number.isFinite(failures[0]?.at)).toBe(true);
	expect(readinessFailures[0]).toMatchObject({ originKey: KEY, detail: "broker unavailable" });
	expect(Number.isFinite(readinessFailures[0]?.at)).toBe(true);
});

test("readiness observes bind failures even when the durable SLO recorder throws", async () => {
	const readinessFailures: Array<{ originKey: string; detail: string; at: number }> = [];
	await harness(new ScriptedSessionPort(), {}, undefined, {
		onSloEvent: () => {
			throw new Error("SLO storage unavailable");
		},
		onBindFailure: (input) => readinessFailures.push(input),
	});

	expect(() => manager!.recordBindFailure(KEY, "broker unavailable")).toThrow("SLO storage unavailable");
	expect(readinessFailures).toHaveLength(1);
	expect(readinessFailures[0]).toMatchObject({ originKey: KEY, detail: "broker unavailable" });
});

test("actor immediately dispatches durable inbound with one deterministic caller op-ref, then completes on tail terminal", async () => {
	const port = new ScriptedSessionPort({
		onSend: (input, scripted) => scripted.complete(input.opRef, "persona reply"),
	});
	const terminal: string[] = [];
	const sessionCreateSuccesses: Array<{ originKey: string; at: number }> = [];
	await harness(port, { terminal: (text) => terminal.push(text) }, undefined, {
		onSessionReady: (input) => sessionCreateSuccesses.push(input),
	});
	enqueue("m-1", "hello");
	await manager?.notifyInbound(KEY);
	await eventually(() => terminal.length === 1, "tail terminal did not reach lifecycle");

	expect(port.sends).toHaveLength(1);
	const send = port.sends[0]!;
	expect(send.text).toBe("hello");
	expect(send.opRef).toBe(latestOpRef);
	expect(send.opRef).toMatch(/^gw-p-[0-9a-f]{32}$/);
	expect(terminal).toEqual(["persona reply"]);
	expect(sessionCreateSuccesses[0]?.originKey).toBe(KEY);
	expect(Number.isFinite(sessionCreateSuccesses[0]?.at)).toBe(true);
	expect(database?.inbox.pendingCount(KEY)).toBe(0);
	expect(database?.inbox.turnRow(latestOpRef)).toMatchObject({ state: "done", turn_state: "done" });

	enqueue("m-2", "hello again");
	await manager?.notifyInbound(KEY);
	await eventually(() => terminal.length === 2, "reused session turn did not complete");
	expect(port.sends).toHaveLength(2);
	expect(sessionCreateSuccesses).toHaveLength(2);
});

test("oversized text plus images is a local terminal failure and does not hold an unknown-status live host", async () => {
	class PayloadLimitSessionPort extends ScriptedSessionPort {
		readonly oversizedAttempts: Array<Parameters<ScriptedSessionPort["send"]>[0]> = [];

		override async send(input: Parameters<ScriptedSessionPort["send"]>[0]) {
			try {
				serializeRelayRequestFrame(input.sessionId, {
					type: "control_request",
					id: "",
					connectionId: "",
					operation: "turn.prompt",
					input: {
						text: input.text,
						clientRef: input.opRef,
						...(input.images?.length ? { images: input.images } : {}),
					},
					confirm: false,
				});
			} catch (error) {
				if (error instanceof RelayPayloadTooLargeError) {
					this.oversizedAttempts.push(input);
					input.onPayloadTooLarge?.();
				}
				throw error;
			}
			return await super.send(input);
		}
	}
	const port = new PayloadLimitSessionPort();
	const notices: string[] = [];
	const logs: string[] = [];
	await harness(
		port,
		{
			failureError: (error) => notices.push(formatFailureNotice(error)),
			imagesFor: (messageId) =>
				messageId === "oversized" ? [{ data: "AQ==".repeat(20_000), mimeType: "image/jpeg" }] : undefined,
		},
		(line) => logs.push(line),
	);
	enqueue("oversized", "x".repeat(220_000));
	enqueue("after-oversized", "next pending message");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "the pending message after the local rejection did not dispatch");
	const rejected = port.oversizedAttempts[0]!;
	const rejectedOpRef = rejected.opRef;
	expect(rejected.text).toBe("x".repeat(220_000));
	expect(rejected.images?.length).toBe(1);
	expect((await port.liveness({ sessionId: rejected.sessionId, repo: rejected.repo })).live).toBe(true);
	expect(port.statusReads).toEqual([]);
	expect(port.sends.map((send) => send.text)).toEqual(["next pending message"]);
	expect(port.sends.map((send) => send.opRef)).not.toContain(rejectedOpRef);
	expect(database!.inbox.turnRow(rejectedOpRef)).toMatchObject({
		state: "done",
		turn_state: "done",
		terminal_delivery_id: JSON.stringify({ none: "turn_failed" }),
	});
	expect(database!.core.metaGet(`persona-local-preflight-rejection:${rejectedOpRef}`)).toBeUndefined();
	expect(notices).toHaveLength(1);
	expect(notices[0]).toContain("prompt_too_large");
	expect(notices[0]).toContain("before it was sent");
	expect(notices[0]).toContain("reduce the text or number of images");
	expect(logs.some((line) => line.includes(`persona_send_preflight_rejected`) && line.includes(rejectedOpRef))).toBe(
		true,
	);
	port.complete(port.sends[0]!.opRef, "next reply");
	await manager!.tick(KEY);
});

test("model-not-found settles the turn and a transient model.set failure still retries", async () => {
	const selection = "google-antigravity/gemini-4-hydrogen-xhigh";
	class ModelSetFailurePort extends ScriptedSessionPort {
		modelAttempts = 0;

		constructor() {
			super({
				onBind: (input) => `model-session-${input.epoch}`,
				onSend: (input, scripted) => scripted.complete(input.opRef, "model recovered"),
			});
		}

		override async setModel(input: Parameters<ScriptedSessionPort["setModel"]>[0]) {
			this.modelAttempts++;
			if (this.modelAttempts === 1) {
				const message = `Model "${selection}" was not found.`;
				throw new GjcCliError(
					`gjc sdk model.set reported failure: ${JSON.stringify({ code: "invalid_input", message })}`,
					0,
					"",
					{ code: "invalid_input", message },
				);
			}
			if (this.modelAttempts === 2)
				throw new GjcCliError("gjc sdk model.set reported failure: timeout", 0, "", {
					code: "timeout",
					message: "SDK session Router startup timed out.",
				});
			return await super.setModel(input);
		}
	}

	const port = new ModelSetFailurePort();
	const notices: string[] = [];
	const timers: Array<{ readonly work: () => void; readonly delayMs: number }> = [];
	await harness(
		port,
		{
			effectiveModel: selection,
			failureError: (error) => notices.push(formatFailureNotice(error)),
		},
		undefined,
		{
			setTimeout: (work, delayMs) => {
				const timer = { work, delayMs };
				timers.push(timer);
				return timer;
			},
			clearTimeout: () => {},
		},
	);

	enqueue("model-not-found", "fail before send");
	await manager!.notifyInbound(KEY);
	const failedOpRef = latestOpRef;
	await eventually(
		() => database!.inbox.turnRow(failedOpRef)?.turn_state === "done",
		"the model-not-found turn did not settle",
	);
	expect(database!.inbox.turnRow(failedOpRef)).toMatchObject({
		state: "done",
		turn_state: "done",
		terminal_delivery_id: JSON.stringify({ none: "turn_failed" }),
	});
	expect(port.modelAttempts).toBe(1);
	expect(timers).toEqual([]);
	expect(notices).toHaveLength(1);
	expect(notices[0]).toContain(selection);
	expect(notices[0]).toContain("/model");

	enqueue("model-after-not-found", "send after the failure");
	await manager!.notifyInbound(KEY);
	await eventually(
		() => port.modelAttempts === 2 && timers.length === 1,
		"transient model.set failure was not retried",
	);
	expect(port.sends).toEqual([]);
	expect(timers.map((timer) => timer.delayMs)).toEqual([2_000]);

	timers[0]!.work();
	await eventually(() => port.sends.length === 1, "model.set retry did not dispatch the later message");
	expect(port.modelAttempts).toBe(3);
	expect(port.sends.map((send) => send.text)).toEqual(["send after the failure"]);
	expect(notices).toHaveLength(1);
	await eventually(
		() => database!.inbox.turnRow(port.sends[0]!.opRef)?.turn_state === "done",
		"the later message did not finish after the transient retry",
	);
});

test("actual relay envelope rejection is durable before actor error handling and survives restart", async () => {
	const relay = scriptedRelay(() => ({ ok: true, result: {} }));
	let broker: BrokerSessionPort;
	let runner: TailRunner;
	let originalTail: TailHandle | undefined;
	let realTransport = true;
	let rejected = false;
	let markerAtDecision: string | undefined;
	let fencedAtDecision: boolean | undefined;
	let pendingRequestAtDecision: string | undefined;
	class CrashBeforeActorCatchPort extends ScriptedSessionPort {
		override async attachTail(input: TailAttachInput) {
			if (!realTransport) return await super.attachTail(input);
			originalTail = await runner.attach(input);
			return originalTail;
		}

		override async send(input: Parameters<ScriptedSessionPort["send"]>[0]) {
			if (!realTransport) return await super.send(input);
			try {
				return await broker.send({
					...input,
					onPayloadTooLarge: () => {
						input.onPayloadTooLarge?.();
						markerAtDecision = database!.core.metaGet(`persona-local-preflight-rejection:${input.opRef}`);
						fencedAtDecision = database!.inbox.sendAttempted(input.opRef);
						pendingRequestAtDecision = database!.bindings.brokerOperation(
							database!.bindings.authority!,
							"turn.prompt",
							JSON.stringify([input.sessionId, input.opRef]),
						)?.requestJson;
					},
				});
			} catch (error) {
				if (!(error instanceof RelayPayloadTooLargeError)) throw error;
				rejected = true;
				// The process disappears before its actor sees the rejected promise.
				return await new Promise<never>(() => {});
			}
		}
	}
	const port = new CrashBeforeActorCatchPort();
	await harness(port);
	runner = new TailRunner({ stream: relay.spawn, repo: join(home, "workspace") });
	broker = new BrokerSessionPort({
		authority: database!.bindings.authority!,
		database: database!,
		cli: async () => {
			throw new Error("unexpected CLI call");
		},
		tailRunner: runner,
	});
	const opRef = personaTurnOpRef("instance-test", KEY, 0, "near-limit");
	const emptyFrame = {
		type: "control_request",
		id: "",
		connectionId: "",
		operation: "turn.prompt",
		input: { text: "", clientRef: opRef },
		confirm: false,
	};
	const text = "x".repeat(MAX_RELAY_REQUEST_FRAME_BYTES - Buffer.byteLength(JSON.stringify(emptyFrame)) - 5);
	expect(
		Buffer.byteLength(serializeRelayRequestFrame("session-1", { ...emptyFrame, input: { text, clientRef: opRef } })),
	).toBe(MAX_RELAY_REQUEST_FRAME_BYTES - 5);
	enqueue("near-limit", text);
	enqueue("after-crash", "continue after rejection");
	void manager!.notifyInbound(KEY);
	await eventually(() => rejected, "actual relay envelope did not reject the near-limit prompt");
	expect(latestOpRef).toBe(opRef);
	expect(markerAtDecision).toBe("prompt_too_large");
	expect(fencedAtDecision).toBe(false);
	expect(pendingRequestAtDecision).toBeDefined();
	expect(relay.requests.filter((request) => request.operation === "turn.prompt")).toEqual([]);
	expect(database!.core.metaGet(`persona-local-preflight-rejection:${opRef}`)).toBe("prompt_too_large");

	// Restore the journal state captured inside the callback, before the port's
	// unwritten-request cleanup, to model a crash at that exact boundary.
	const scope = JSON.stringify(["session-1", opRef]);
	database!.transaction((tx) =>
		database!.bindings.beginBrokerOperation(tx, database!.bindings.authority!, {
			operation: "turn.prompt",
			scope,
			operationRef: opRef,
			requestJson: pendingRequestAtDecision!,
		}),
	);
	await originalTail!.close();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	realTransport = false;
	registerFixtureBindings(port);
	const notices: string[] = [];
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFailure: ({ error }) => {
				notices.push(formatFailureNotice(error));
			},
		}),
	});
	await manager.recover();
	await eventually(
		() => port.sends.some((send) => send.text === "continue after rejection"),
		"later message did not dispatch",
	);
	expect(notices).toHaveLength(1);
	expect(notices[0]).toContain("prompt_too_large");
	expect(port.statusReads.filter((read) => read.opRef === opRef)).toEqual([]);
	expect(port.sends.some((send) => send.opRef === opRef)).toBe(false);
	expect(database.inbox.turnRow(opRef)).toMatchObject({ state: "done", turn_state: "done" });
	expect(database.core.metaGet(`persona-local-preflight-rejection:${opRef}`)).toBeUndefined();
	expect(database.bindings.brokerOperation(database.bindings.authority!, "turn.prompt", scope)).toBeUndefined();
});

test("a fitting real relay request commits its send fence before the write", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	await establishStoredSession(port, "fence-fixture");
	const binding = database!.bindings.getSessionRecord(KEY)!;
	enqueue("fence-write", "fits");
	database!.transaction((tx) =>
		database!.inbox.bindTurn(tx, {
			messageId: "fence-write",
			originKey: KEY,
			epoch: binding.epoch,
			opRef: "gw-real-fence",
			sessionId: binding.sessionId,
		}),
	);
	let fenceAtWrite = false;
	const relay = scriptedRelay(() => {
		fenceAtWrite = database!.inbox.sendAttempted("gw-real-fence");
		return { ok: true, result: {} };
	});
	const runner = new TailRunner({ stream: relay.spawn, repo: join(home, "workspace") });
	const broker = new BrokerSessionPort({
		authority: database!.bindings.authority!,
		database: database!,
		cli: async () => {
			throw new Error("unexpected CLI call");
		},
		tailRunner: runner,
	});
	const tail = await runner.attach({
		sessionId: binding.sessionId,
		repo: join(home, "workspace"),
		brokerGeneration: 1,
	});
	let fenced = false;
	try {
		await broker.send({
			sessionId: binding.sessionId,
			repo: join(home, "workspace"),
			text: "fits",
			opRef: "gw-real-fence",
			relay: tail,
			beforeWrite: () => {
				expect(relay.requests.filter((request) => request.operation === "turn.prompt")).toEqual([]);
				expect(database!.transaction((tx) => database!.inbox.markSendAttempted(tx, "gw-real-fence"))).toBe(true);
				fenced = true;
			},
		});
		expect(fenced).toBe(true);
		expect(fenceAtWrite).toBe(true);
		expect(relay.requests.filter((request) => request.operation === "turn.prompt")).toHaveLength(1);
	} finally {
		await tail.close();
	}
});

test("dispatch settles a locally rejected unfenced turn even after recovery was already scanned", async () => {
	const port = new ScriptedSessionPort();
	const notices: string[] = [];
	await harness(port, { failureError: (error) => notices.push(formatFailureNotice(error)) });
	const stored = await establishStoredSession(port, "dispatch-rejection-fixture");
	const opRef = personaTurnOpRef("instance-test", KEY, 0, "dispatch-rejection");
	enqueue("dispatch-rejection", "rejected before write");
	database!.transaction((tx) => {
		database!.inbox.bindTurn(tx, {
			messageId: "dispatch-rejection",
			originKey: KEY,
			epoch: 0,
			opRef,
			sessionId: stored.sessionId,
		});
		database!.core.metaSet(`persona-local-preflight-rejection:${opRef}`, "prompt_too_large");
	});
	enqueue("dispatch-after-rejection", "later message");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.some((send) => send.text === "later message"), "later message did not dispatch");
	expect(notices).toHaveLength(1);
	expect(notices[0]).toContain("prompt_too_large");
	expect(port.sends.some((send) => send.opRef === opRef)).toBe(false);
	expect(port.statusReads.filter((read) => read.opRef === opRef)).toEqual([]);
	expect(database!.inbox.turnRow(opRef)).toMatchObject({ state: "done", turn_state: "done" });
	expect(database!.core.metaGet(`persona-local-preflight-rejection:${opRef}`)).toBeUndefined();
});

test("a size-shaped error after acceptance remains ambiguous without local rejection evidence", async () => {
	class PostWriteSizeErrorPort extends ScriptedSessionPort {
		override async send(input: Parameters<ScriptedSessionPort["send"]>[0]): Promise<never> {
			await super.send(input);
			throw new RelayPayloadTooLargeError(input.sessionId, MAX_RELAY_REQUEST_FRAME_BYTES + 1);
		}
	}
	const port = new PostWriteSizeErrorPort();
	const notices: string[] = [];
	await harness(port, { failureError: (error) => notices.push(formatFailureNotice(error)) });
	enqueue("post-write-size-error", "accepted before error");
	await manager!.notifyInbound(KEY);
	const sent = port.sends[0]!;
	expect(database!.inbox.sendAttempted(sent.opRef)).toBe(true);
	expect(database!.core.metaGet(`persona-local-preflight-rejection:${sent.opRef}`)).toBeUndefined();
	expect(notices).toEqual([]);
	await manager!.stop();
	manager = new PersonaSessionManager({
		database: database!,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		onTurnStart: ({ trigger }) => ({ text: trigger.body }),
	});
	await manager.recover();
	expect(port.sends).toHaveLength(1);
	expect(port.statusReads.some((read) => read.opRef === sent.opRef)).toBe(true);
	expect(database!.inbox.turnRow(sent.opRef)?.turn_state).not.toBe("done");
});

for (const outcome of ["complete", "incomplete", "in_flight"] as const)
	test(`recovery does not require a tail for proven terminal status (${outcome})`, async () => {
		const port = new ScriptedSessionPort();
		await harness(port);
		enqueue("recover-without-tail", "execute only once");
		await manager!.notifyInbound(KEY);
		const send = port.sends[0]!;
		await manager!.stop();
		if (outcome !== "in_flight") port.seedOperation(send.opRef, send.sessionId, "terminal_ok", "original result");
		if (outcome === "incomplete") {
			const report = await port.status(send);
			port.setWorkerOutputFixture(send.opRef, {
				exitCode: 0,
				stderr: "",
				stdout: JSON.stringify({
					ok: true,
					result: {
						...report.status,
						kind: "prompt",
						clientRef: send.opRef,
						content: {
							version: 1,
							type: "text",
							text: "partial",
							byteLength: 7,
							truncated: true,
						},
					},
				}),
			});
		}
		let attaches = 0;
		port.attachTail = async () => {
			attaches++;
			throw new Error("protocol_error: broker tail timeout");
		};
		const terminals: string[] = [];
		const logs: string[] = [];
		manager = new PersonaSessionManager({
			database: database!,
			port,
			instanceId: "instance-test",
			repo: join(home, "workspace"),
			log: (line) => logs.push(line),
			onTurnStart: ({ trigger }) => ({
				text: trigger.body,
				onTerminal: ({ text }) => {
					terminals.push(text);
				},
			}),
		});
		await manager.recover();
		await manager.reconcile(KEY);
		expect(port.sends).toHaveLength(1);
		if (outcome === "in_flight") {
			expect(attaches).toBeGreaterThan(0);
			expect(port.workerOutputReads).toHaveLength(0);
			expect(logs.some((line) => line.includes("protocol_error"))).toBe(true);
		} else {
			expect(attaches).toBe(0);
			expect(port.workerOutputReads.length).toBeGreaterThan(0);
			expect(
				port.workerOutputReads.every((read) => read.opRef === send.opRef && read.sessionId === send.sessionId),
			).toBe(true);
		}
		expect(terminals).toEqual(outcome === "complete" ? ["original result"] : []);
		expect(database!.inbox.turnRow(send.opRef)?.turn_state).toBe(outcome === "complete" ? "done" : "accepted");
		if (outcome === "incomplete") expect(logs.some((line) => line.includes("reason=incomplete_body"))).toBe(true);
	});

for (const answer of ["owned original answer", ""])
	test(`terminal recovery reads only the accepted original operation (empty=${answer === ""})`, async () => {
		const port = new ScriptedSessionPort();
		const terminal: string[] = [];
		await harness(port, { terminal: (text) => terminal.push(text) });
		enqueue("original", "execute once");
		await manager!.notifyInbound(KEY);
		const send = port.sends[0]!;
		port.fetchAssistantSince = async () => {
			throw new Error("transcript.list returned no page items");
		};
		let latestReads = 0;
		port.fetchLastAssistant = async () => {
			latestReads++;
			return { text: "WRONG_LATEST_OPERATION", pages: 1, complete: true };
		};
		port.seedOperation(send.opRef, send.sessionId, "terminal_ok", answer);
		port.seedOperation("unrelated-newer-op", send.sessionId, "terminal_ok", "WRONG_LATEST_OPERATION");
		await manager!.reconcile(KEY);
		await eventually(() => terminal.length === 1, "original output was not recovered");
		await manager!.reconcile(KEY);
		expect(terminal).toEqual([answer]);
		expect(latestReads).toBe(0);
		expect(port.workerOutputReads).toHaveLength(1);
		expect(port.workerOutputReads[0]).toMatchObject({ sessionId: send.sessionId, opRef: send.opRef });
		expect(port.workerOutputReads[0]!.notBeforeMs).toBeGreaterThanOrEqual(
			Date.parse(database!.inbox.turnDispatchedAt(send.opRef)!),
		);
		expect(database!.inbox.turnRow(send.opRef)?.turn_state).toBe("done");
		expect(port.sends).toHaveLength(1);
	});

for (const evidence of ["missing", "truncated", "mismatch"] as const)
	test(`terminal recovery holds ${evidence} original content without substituting the latest answer`, async () => {
		const port = new ScriptedSessionPort();
		const terminal: string[] = [];
		const logs: string[] = [];
		await harness(port, { terminal: (text) => terminal.push(text) }, (line) => logs.push(line));
		enqueue("held-original", "execute once");
		await manager!.notifyInbound(KEY);
		const send = port.sends[0]!;
		port.seedOperation(send.opRef, send.sessionId, "terminal_ok", "owned answer");
		const status = (await port.status(send)).status;
		port.setWorkerOutputFixture(send.opRef, {
			exitCode: 0,
			stderr: "",
			stdout: JSON.stringify({
				ok: true,
				result: {
					...status,
					kind: "prompt",
					clientRef: evidence === "mismatch" ? "wrong-operation" : send.opRef,
					...(evidence === "missing"
						? {}
						: {
								content: {
									version: 1,
									type: "text",
									text: "WRONG_LATEST_OPERATION",
									byteLength: new TextEncoder().encode("WRONG_LATEST_OPERATION").length,
									truncated: evidence === "truncated",
								},
							}),
				},
			}),
		});
		let alternateReads = 0;
		port.fetchLastAssistant = async () => {
			alternateReads++;
			return { text: "WRONG_LATEST_OPERATION", pages: 1, complete: true };
		};
		port.fetchAssistantSince = port.fetchLastAssistant;
		await manager!.reconcile(KEY);
		await eventually(() => port.workerOutputReads.length > 0, "original result was not queried");
		await manager!.reconcile(KEY);
		expect(terminal).toEqual([]);
		expect(alternateReads).toBe(0);
		const reason =
			evidence === "missing" ? "output_pending" : evidence === "truncated" ? "incomplete_body" : "identity_mismatch";
		expect(logs.some((line) => line.includes(`reason=${reason}`))).toBe(true);
		expect(database!.inbox.turnRow(send.opRef)?.turn_state).toBe("accepted");
		expect(port.sends).toHaveLength(1);
	});

test("stop fences a pending original-result callback before delivery or database mutation", async () => {
	const port = new ScriptedSessionPort();
	const terminal: string[] = [];
	await harness(port, { terminal: (text) => terminal.push(text) });
	enqueue("stop-original", "execute once");
	await manager!.notifyInbound(KEY);
	const send = port.sends[0]!;
	const fetch = port.fetchWorkerOutput.bind(port);
	let release!: () => void;
	const blocked = new Promise<void>((resolve) => {
		release = resolve;
	});
	let entered = false;
	port.fetchWorkerOutput = async (input) => {
		// Capture proven evidence before stop, so the actor must perform its own fence.
		const result = await fetch(input);
		entered = true;
		await blocked;
		return result;
	};
	port.seedOperation(send.opRef, send.sessionId, "terminal_ok", "late original answer");
	await manager!.reconcile(KEY);
	await eventually(() => entered, "original result read did not begin");
	const before = database!.inbox.turnRow(send.opRef);
	const stopping = manager!.stop();
	release();
	await stopping;
	expect(terminal).toEqual([]);
	expect(database!.inbox.turnRow(send.opRef)).toEqual(before);
	expect(port.sends).toHaveLength(1);
});

test("a message admitted while a persistent turn is running becomes an operator-gated steer", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("m-1", "first");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "initial persistent send did not start");
	expect(port.sends).toHaveLength(1);
	enqueue("m-2", "correction");
	await manager?.notifyInbound(KEY);

	expect(port.steers).toHaveLength(1);
	expect(port.steers[0]).toMatchObject({ sessionId: port.sends[0]!.sessionId });
	expect(port.steers[0]!.text.endsWith("\ncorrection")).toBe(true);
	expect(database?.inbox.turnRows(latestOpRef)).toEqual(
		expect.arrayContaining([
			expect.objectContaining({
				message_id: "m-2",
				turn_role: "steer",
				turn_state: "done",
				turn_op_ref: latestOpRef,
			}),
		]),
	);
	port.complete(port.sends[0]!.opRef, "done");
	await eventually(
		() => database?.inbox.turnRow(latestOpRef)?.turn_state === "done",
		"accepted turn did not reconcile terminal",
	);
});

test("a held turn in recovery_hold must not absorb new inbound as steers; new inbound remains pending for a fresh trigger", async () => {
	// Regression test for the bug where held ops absorbed all new inbound as steers,
	// preventing mentions and new messages from ever reaching the user (2026-10-05).
	const port = new GhostSendPort();
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));

	enqueue("first-msg", "initial message");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sendAttempts.length === 1, "first send attempt did not start");
	const firstOpRef = port.sendAttempts[0]!.opRef;

	// The first send failed with ambiguous error (timeout)
	expect(port.sends).toHaveLength(0);
	await manager!.tick(KEY);

	// Wait for recovery_hold to be logged with operation_state_unknown
	await eventually(
		() => logs.some((line) => line.includes("recovery_hold") && line.includes("operation_state_unknown")),
		"turn did not enter recovery_hold",
	);

	// New message arrives while the turn is held
	enqueue("second-msg", "mentioned message");
	await manager?.notifyInbound(KEY);

	// With the fix: the second message should NOT be absorbed as a steer.
	// It remains pending so it can start a fresh trigger later.
	await Bun.sleep(50);

	// Verify: no steers (the message was not absorbed into the held turn)
	expect(port.steers).toHaveLength(0);
	// Only the first failed attempt, no new send yet
	expect(port.sends).toHaveLength(0);
	// The second message should still be pending in the database
	const pending = database?.inbox.pendingOldest(KEY);
	expect(pending?.message_id).toBe("second-msg");
	// It should not have been associated with the first turn
	expect(pending?.turn_op_ref).toBeNull();
});

// gajae-code redacts a post-start failure's message to one fixed sentence, so
// the runtime code is the entire diagnosis. Six lost turns on one host produced
// six identical code-free lines (#244); the code is what tells them apart.
test("a post-start prompt failure delivers the runtime's code and logs its bounded classifiers", async () => {
	const port = new ScriptedSessionPort();
	const notices: string[] = [];
	const logs: string[] = [];
	await harness(port, { failureError: (error) => notices.push(formatFailureNotice(error)) }, (line) => logs.push(line));
	enqueue("post-start-failure", "work that failed after it started");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	port.fail(first.opRef, "Agent run failed after execution started.", {
		code: "prompt_failed",
		outcome: { kind: "failed", phase: "post_start", category: "agent_runtime", provenance: "agent_failed" },
	});

	await manager!.tick(KEY);
	await eventually(() => notices.length === 1, "post-start failure did not reach the lifecycle");
	expect(notices[0]).toBe("[turn failed] prompt_failed: Agent run failed after execution started.");
	expect(port.sends).toHaveLength(1);
	// `prompt_failed` is not rebindable: a new session does not fix a runtime fault.
	expect(notices[0]).not.toContain("/new");
	const terminalLine = logs.find((line) => line.startsWith("terminal_failure "));
	expect(terminalLine).toContain(
		"code=prompt_failed provider_code=prompt_failed phase=post_start category=agent_runtime provenance=agent_failed",
	);
	expect(terminalLine).toContain("cause=Agent run failed after execution started");
	// The redacted cause joins gajae-code's local `SDK invocation failed` record only by these ids.
	expect(terminalLine).toContain(`command=command-${first.opRef} turn=turn-${first.opRef}`);
});

// #210: a bash call blocked on an interactive auth prompt (`op whoami`) timed
// out and took the whole turn with it. The notice said only the redacted
// sentence, and the reply the persona had already written was discarded.
test("a turn that fails with a tool still running names the tool and hands over the answer it already wrote", async () => {
	let now = 1_000_000;
	const port = new ScriptedSessionPort();
	const failures: { notice: string; recovered?: string }[] = [];
	const logs: string[] = [];
	const frames: string[] = [];
	home = await mkdtemp(join(tmpdir(), "gajaeway-persona-session-"));
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		log: (line) => logs.push(line),
		now: () => now,
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFrame: ({ frame }) => {
				frames.push(frame.rawKind);
			},
			onFailure: ({ error, recoveredText }) => {
				failures.push({ notice: formatFailureNotice(error), ...(recoveredText ? { recovered: recoveredText } : {}) });
			},
		}),
	});
	const probes: number[] = [];
	port.fetchAssistantSince = async (input) => {
		probes.push(input.notBeforeMs);
		return { text: "the answer written before the tool hung", pages: 1, complete: true, stopReason: "stop" };
	};
	enqueue("tool-timeout", "check the 1password session");
	await manager.notifyInbound(KEY);
	const first = port.sends[0]!;
	port.emitTool(first.sessionId, { toolName: "bash", args: { command: "op whoami" } });
	await eventually(() => frames.includes("tool_execution_start"), "tool start did not reach the actor");
	now += 300_000;
	port.fail(first.opRef, "Agent run failed after execution started.", { code: "prompt_failed" });
	await eventually(() => failures.length === 1, "failure did not reach the lifecycle");

	expect(failures[0]!.notice).toBe(
		"[turn failed] prompt_failed: Agent run failed after execution started. (a bash call had been running for 300s without finishing)",
	);
	expect(failures[0]!.recovered).toBe("the answer written before the tool hung");
	expect(probes).toHaveLength(1);
	const terminalLine2 = logs.find((line) => line.startsWith("terminal_failure "));
	expect(terminalLine2).toContain(
		"code=prompt_failed provider_code=prompt_failed phase=unknown category=unknown provenance=unknown",
	);
	expect(terminalLine2).toContain("cause=Agent run failed after execution started");
	expect(terminalLine2).toContain("open_tool=bash open_tool_elapsed_ms=300000");
	expect(logs.some((line) => line.startsWith("failed_turn_answer_recovered "))).toBe(true);
});

for (const held of [false, true]) {
	test(`failed-turn transcript recovery rejects a non-concluded answer (held=${held})`, async () => {
		const now = 1_000_000;
		const port = new ScriptedSessionPort();
		const failures: { notice: string; recovered?: string }[] = [];
		home = await mkdtemp(join(tmpdir(), "gajaeway-persona-session-"));
		database = await Store.open(join(home, "gateway.db"));
		registerFixtureBindings(port);
		manager = new PersonaSessionManager({
			database,
			port,
			instanceId: "instance-test",
			repo: join(home, "workspace"),
			now: () => now,
			onTurnStart: ({ trigger }) => ({
				text: trigger.body,
				onFrame: () => (held ? "held" : undefined),
				onFailure: ({ error, recoveredText }) => {
					failures.push({
						notice: formatFailureNotice(error),
						...(recoveredText ? { recovered: recoveredText } : {}),
					});
				},
			}),
		});
		port.fetchAssistantSince = async () => ({
			text: "partial narration",
			pages: 1,
			complete: true,
			stopReason: "toolUse",
		});
		enqueue(held ? "held-provenance" : "plain-failure", "do work");
		await manager.notifyInbound(KEY);
		const first = port.sends[0]!;
		if (held) {
			port.emitAssistant(first.sessionId, "partial narration", "held-frame", first.opRef);
			await eventually(
				() => database!.core.metaGet(`held-output:${first.opRef}`) !== undefined,
				"held provenance was not persisted",
			);
		}
		port.fail(first.opRef, "Agent run failed after execution started.", { code: "prompt_failed" });
		await eventually(() => failures.length === 1, "failure did not reach the lifecycle");
		expect(failures[0]!.recovered).toBeUndefined();
	});
}
test("a recovered failure answer seals its terminal plan and resolves a held receipt (#951)", async () => {
	let now = 1_000_000;
	const port = new ScriptedSessionPort();
	const failures: string[] = [];
	const frames: string[] = [];
	home = await mkdtemp(join(tmpdir(), "gajaeway-persona-session-"));
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		now: () => now,
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFrame: ({ frame }) => {
				frames.push(frame.rawKind);
			},
			onFailure: ({ turn }) => {
				failures.push(turn.opRef);
				database!.transaction((tx) => {
					database!.inbox.claimTerminal(tx, turn.opRef, 0, "recovered-answer");
					database!.outbox.create(tx, {
						deliveryId: "recovered-answer",
						turnId: turn.opRef,
						originKey: KEY,
						payloadJson: "{}",
					});
					database!.outbox.confirm(tx, "recovered-answer");
				});
			},
		}),
	});
	port.fetchAssistantSince = async () => ({ text: "answer recovered from transcript", pages: 1, complete: true });
	enqueue("recovered-seal", "work that failed");
	await manager.notifyInbound(KEY);
	const first = port.sends[0]!;
	const receiptKey = inboxReconciliationKey("recovered-seal", 0, first.opRef);
	database.core.metaSet(
		receiptKey,
		JSON.stringify({
			messageId: "recovered-seal",
			originKey: KEY,
			opRef: first.opRef,
			sourceEpoch: 0,
			checkedAt: new Date(now).toISOString(),
			outcome: "held",
			semanticCompletion: "unverified",
			reason: "ambiguous_terminal",
			nextCheckAt: null,
			intervention: null,
			owner: null,
			evidence: {
				sessionId: first.sessionId,
				turnState: "bound",
				sendAttempted: true,
				promptJournalPresent: false,
				terminalDeliveryIds: [],
			},
		}),
	);
	port.emitTool(first.sessionId, { toolName: "bash", args: { command: "op whoami" } });
	await eventually(() => frames.includes("tool_execution_start"), "tool start did not reach the actor");
	now += 300_000;
	port.fail(first.opRef, "Agent run failed after execution started.", { code: "prompt_failed" });
	await eventually(() => failures.length === 1, "failure did not reach the lifecycle");
	await eventually(() => database!.inbox.turnRow(first.opRef)?.state === "done", "failed turn did not complete");
	expect(JSON.parse(database.core.metaGet(receiptKey)!).outcome).toBe("delivered");
});

test("a failed turn whose answer already reached the tail neither re-reads the transcript nor blames a finished tool", async () => {
	const port = new ScriptedSessionPort();
	const failures: { notice: string; recovered?: string }[] = [];
	home = await mkdtemp(join(tmpdir(), "gajaeway-persona-session-"));
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFailure: ({ error, recoveredText }) => {
				failures.push({ notice: formatFailureNotice(error), ...(recoveredText ? { recovered: recoveredText } : {}) });
			},
		}),
	});
	let probes = 0;
	port.fetchAssistantSince = async () => {
		probes++;
		return { text: "must not be re-delivered", pages: 1, complete: true };
	};
	enqueue("visible-then-fail", "work");
	await manager.notifyInbound(KEY);
	const first = port.sends[0]!;
	port.emitTool(first.sessionId, { toolName: "bash" });
	port.emitToolEnd(first.sessionId, "bash");
	port.emitAssistant(first.sessionId, "already shown", "shown", first.opRef);
	port.fail(first.opRef, "Agent run failed after execution started.", { code: "prompt_failed" });
	await eventually(() => failures.length === 1, "failure did not reach the lifecycle");
	expect(failures[0]).toEqual({ notice: "[turn failed] prompt_failed: Agent run failed after execution started." });
	expect(probes).toBe(0);
});

test("a rebindable post-start code keeps its /new hint, and a codeless failure still has a diagnosis", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const notices: string[] = [];
	await harness(port, { failureError: (error) => notices.push(formatFailureNotice(error)) });
	enqueue("rebindable-failure", "first");
	await manager!.notifyInbound(KEY);
	port.fail(port.sends[0]!.opRef, "Agent run failed after execution started.", { code: "spawn_failed" });
	await eventually(() => notices.length === 1, "rebindable failure did not reach the lifecycle");
	expect(notices[0]).toBe(
		"[turn failed] spawn_failed: Agent run failed after execution started. Send /new to rebind this conversation.",
	);

	enqueue("codeless-failure", "second");
	await manager!.notifyInbound(KEY);
	const second = port.sends[1]!;
	// A child killed mid-write reports neither code nor message.
	port.fail(second.opRef, "");
	await eventually(() => notices.length === 2, "codeless failure did not reach the lifecycle");
	expect(notices[1]).toBe("[turn failed] session status failed");
});

test("post-start failure captures real error message in terminal_failure log (#408)", async () => {
	const port = new ScriptedSessionPort();
	const notices: string[] = [];
	const logs: string[] = [];
	await harness(port, { failureError: (error) => notices.push(formatFailureNotice(error)) }, (line) => logs.push(line));
	enqueue("boom-failure", "work that throws an error");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	// Failure with error.code and outcome with failureCauseDiagnostic to test real cause capture (#408)
	port.fail(first.opRef, "boom", {
		code: "execution_error",
		outcome: {
			kind: "failed",
			phase: "post_start",
			category: "agent_runtime",
			provenance: "agent_failed",
			failureCauseDiagnostic: "Error boom", // Real cause from SDK (#408)
		},
	});
	await eventually(() => notices.length === 1, "error failure did not reach the lifecycle");
	expect(notices[0]).toBe("[turn failed] execution_error: boom");
	// Verify that the real error cause from SDK is captured in terminal_failure log
	const terminalLine = logs.find((line) => line.startsWith("terminal_failure "));
	expect(terminalLine).toContain(
		"code=execution_error provider_code=execution_error phase=post_start category=agent_runtime provenance=agent_failed",
	);
	// Should use failureCauseDiagnostic when available (#408)
	expect(terminalLine).toContain("cause=Error boom");
});

test("failed notice must persist before reset completion and may retry without replaying the prompt", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	let notices = 0;
	await harness(port, {
		failure: () => {
			notices++;
			if (notices === 1) throw new Error("notice persistence interrupted");
		},
	});
	enqueue("failed-notice", "work that must not run twice");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	port.setFailedTurnEvidence(first.sessionId, "unsupported_input_status");
	port.fail(first.opRef);
	await eventually(() => notices === 1, "notice callback did not run");
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	await manager!.tick(KEY);
	await eventually(() => manager!.state(KEY) === "idle", "retrying notice did not settle failure");
	expect(notices).toBe(2);
	expect(port.sends).toHaveLength(1);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
});

test("reset consumes only the failed trigger context, preserving unrelated unread input", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	for (const messageId of ["failed-context", "unrelated-context"]) {
		database!.transaction((tx) =>
			database!.inbox.contextRecord(tx, {
				messageId,
				originKey: KEY,
				body: messageId,
				receivedAt: new Date().toISOString(),
			}),
		);
	}
	enqueue("failed-context", "failed-context");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	port.setFailedTurnEvidence(first.sessionId, "unsupported_input_status");
	port.fail(first.opRef);
	await eventually(() => manager!.state(KEY) === "idle", "failed trigger did not settle");
	expect(database!.inbox.contextDiagnostics(KEY).unread).toBe(1);
	expect(
		database!
			.transaction((tx) => database!.inbox.contextWindow(tx, KEY, "later-message"))
			.rows.map((row) => row.message_id),
	).toEqual(["unrelated-context"]);
});

// Exact failure recovery completes the trigger and resets only the NEXT session.
for (const reason of ["unsupported_input_status", "context_exhausted"] as const)
	test(`${reason} resets next without replay, including tools and visible output`, async () => {
		const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
		const failures: string[] = [];
		const released: string[] = [];
		await harness(port, {
			failure: (message) => {
				expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
				failures.push(message);
			},
			released: (opRef) => released.push(opRef),
		});
		enqueue("failed", "original work");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		port.emitTool(first.sessionId);
		port.emitToolEnd(first.sessionId, "tool");
		port.emitAssistant(first.sessionId, "partial answer", "partial", first.opRef);
		port.setFailedTurnEvidence(first.sessionId, reason);
		port.fail(first.opRef, "failed once");
		await eventually(() => manager!.state(KEY) === "idle", "failed turn did not settle");
		expect(port.sends).toHaveLength(1);
		expect(database!.inbox.turnRow(first.opRef)).toMatchObject({ state: "done", turn_state: "done" });
		expect(failures).toEqual(["failed once"]);
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
		expect(released).toEqual([]);
		port.fail(first.opRef, "duplicate callback");
		await manager!.tick(KEY);
		expect(failures).toHaveLength(1);
		enqueue("next", "new user message");
		await manager!.notifyInbound(KEY);
		expect(port.sends.map((send) => send.text)).toEqual(["original work", "new user message"]);
		expect(port.sends[1]!.sessionId).toBe("session-e1");
		expect(port.sends[1]!.opRef).toBe(personaTurnOpRef("instance-test", KEY, 1, "next"));
	});

test("provider quota exhaustion gives a safe notice and does not reset or rebind the session", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const notices: string[] = [];
	const logs: string[] = [];
	await harness(port, { failureError: (error) => notices.push(formatFailureNotice(error)) }, (line) => logs.push(line));
	const activeManager = manager;
	const activeDatabase = database;
	if (!activeManager || !activeDatabase) throw new Error("test harness did not initialize");
	enqueue("provider-quota", "work");
	await activeManager.notifyInbound(KEY);
	const first = port.sends[0];
	if (!first) throw new Error("quota turn was not dispatched");
	port.setFailedTurnEvidence(first.sessionId, "provider_quota_exhausted");
	port.fail(first.opRef, '402 "Grok Build usage balance exhausted"');
	await eventually(() => activeManager.state(KEY) === "idle", "quota failure did not settle");

	expect(notices).toEqual([
		"[turn failed] provider_quota_exhausted: model provider quota/billing is exhausted (HTTP 402); switch the model preset",
	]);
	expect(notices.join("\n")).not.toContain("Grok Build");
	expect(logs).toContain(`failed_turn_classified origin=${KEY} opRef=${first.opRef} reason=provider_quota_exhausted`);
	expect(logs.some((line) => line.startsWith("session_reset_after_failed_turn "))).toBe(false);
	expect(port.sends).toHaveLength(1);
	expect(activeDatabase.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: first.sessionId });
	expect(activeDatabase.inbox.turnRow(first.opRef)).toMatchObject({ state: "done", turn_state: "done" });
});

test("a provider policy refusal names its category, keeps provider prose private and does not reset the session", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const notices: string[] = [];
	const logs: string[] = [];
	await harness(port, { failureError: (error) => notices.push(formatFailureNotice(error)) }, (line) => logs.push(line));
	const activeManager = manager;
	const activeDatabase = database;
	if (!activeManager || !activeDatabase) throw new Error("test harness did not initialize");
	enqueue("provider-refusal", "summarize this exploit write-up");
	await activeManager.notifyInbound(KEY);
	const first = port.sends[0];
	if (!first) throw new Error("refused turn was not dispatched");
	port.setFailedTurnEvidence(first.sessionId, "provider_refusal", undefined, "cyber");
	// 2026-10-13 shape: gajae-code redacts the post-start failure to its fixed sentence.
	port.fail(first.opRef, "Agent run failed after execution started.", {
		code: "agent_error",
		outcome: {
			code: "agent_error",
			providerCode: "untrusted_safety_stop",
			phase: "post_start",
			category: "unknown",
			provenance: "agent_failed",
		},
	});
	await eventually(() => activeManager.state(KEY) === "idle", "refusal did not settle");

	expect(notices).toEqual([
		"[turn failed] provider_refusal: the model provider refused this request under its usage policy (cyber); rephrase or narrow the request",
	]);
	expect(logs).toContain(`failed_turn_classified origin=${KEY} opRef=${first.opRef} reason=provider_refusal`);
	expect(logs.some((line) => line.startsWith("session_reset_after_failed_turn "))).toBe(false);
	expect(logs.some((line) => line.startsWith("agent_error_retry "))).toBe(false);
	expect(port.sends).toHaveLength(1);
	expect(activeDatabase.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: first.sessionId });
	expect(activeDatabase.inbox.turnRow(first.opRef)).toMatchObject({ state: "done", turn_state: "done" });
});

for (const [label, origin] of [
	["Slack DM", { platform: "slack", kind: "dm", conversationId: "D1026", peerId: "U1026" }],
	["Discord thread", { platform: "discord", kind: "thread", conversationId: "T1026", parentId: "C1026" }],
] as const) {
	test(`${label} rebinds on managed_append_identity_mismatch without replaying or dropping queued input`, async () => {
		const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
		const notices: string[] = [];
		const key = originKey(origin);
		const originRefJson = JSON.stringify(origin);
		const enqueueOn = (messageId: string, body: string) => {
			expect(
				database!.transaction((tx) =>
					database!.inbox.enqueue(tx, { messageId, originKey: key, originRefJson, body, source: "platform" }),
				),
			).toBe(true);
		};
		await harness(port, { failureError: (error) => notices.push(formatFailureNotice(error)) });
		enqueueOn("poison", "first");
		await manager!.notifyInbound(key);
		const first = port.sends[0]!;
		expect(first.sessionId).toBe("session-e0");
		enqueueOn("queued", "second");
		port.fail(first.opRef, "Agent run failed after execution started.", {
			code: "managed_append_identity_mismatch",
			outcome: {
				kind: "failed",
				code: "managed_append_identity_mismatch",
				phase: "post_start",
				category: "agent_runtime",
				provenance: "agent_failed",
			},
		});
		await eventually(
			() => port.sends.length === 2 && database!.inbox.turnRow(first.opRef)?.turn_state === "done",
			"rebound origin did not dispatch its queued message",
		);

		expect(port.sends.map((send) => send.text)).toEqual(["first", "second"]);
		expect(port.sendAttempts.map((send) => send.text)).toEqual(["first", "second"]);
		expect(port.sends[1]).toMatchObject({ sessionId: "session-e1", text: "second" });
		expect(port.binds.map((bind) => bind.epoch)).toEqual([0, 1]);
		expect(database!.bindings.getSessionRecord(key)?.epoch).toBe(1);
		expect(database!.inbox.turnRow(first.opRef)).toMatchObject({ state: "done", turn_state: "done" });
		expect(notices).toEqual([
			"[turn failed] managed_append_identity_mismatch: Agent run failed after execution started. Send /new to rebind this conversation.",
		]);
		expect(port.closes.map((close) => close.sessionId)).toContain("session-e0");
		port.complete(port.sends[1]!.opRef, "second answer");
		await eventually(() => manager!.state(key) === "idle", "queued message did not complete on the rebound session");

		port.fail(first.opRef, "duplicate callback");
		await manager!.tick(key);
		expect(database!.bindings.getSessionRecord(key)?.epoch).toBe(1);
		expect(port.sends).toHaveLength(2);
	});
}

test("a terminal rebind decision survives a gateway restart before the next message", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	await harness(port);
	enqueue("poison-before-restart", "first");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	port.fail(first.opRef, "Agent run failed after execution started.", {
		code: "managed_append_identity_mismatch",
		outcome: {
			kind: "failed",
			code: "managed_append_identity_mismatch",
			phase: "post_start",
			category: "agent_runtime",
			provenance: "agent_failed",
		},
	});
	await eventually(() => manager!.state(KEY) === "idle", "poisoned turn did not settle before restart");
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);

	await manager!.stop();
	manager = new PersonaSessionManager({
		database: database!,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		onTurnStart: ({ trigger }) => ({ text: trigger.body }),
	});
	await manager.recover();
	enqueue("after-restart", "second");
	await manager.notifyInbound(KEY);
	await eventually(() => port.sends.length === 2, "next message after restart was not dispatched");
	expect(port.sends.map((send) => send.text)).toEqual(["first", "second"]);
	expect(port.sends[1]).toMatchObject({ sessionId: "session-e1", text: "second" });
	expect(port.binds.map((bind) => bind.epoch)).toEqual([0, 1]);
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
});

for (const [label, detail] of [
	[
		"provider-supplied code",
		{
			code: "agent_error",
			outcome: {
				kind: "failed",
				code: "agent_error",
				providerCode: "managed_append_identity_mismatch",
				phase: "post_start",
				category: "agent_runtime",
				provenance: "agent_failed",
			},
		},
	],
	[
		"cancelled terminal outcome",
		{
			code: "cancelled",
			outcome: {
				kind: "failed",
				reason: "cancelled",
				code: "cancelled",
				providerCode: "aborted",
				phase: "post_start",
				category: "agent_runtime",
				provenance: "agent_failed",
			},
		},
	],
	[
		"aborted terminal outcome",
		{
			code: "aborted",
			outcome: {
				kind: "failed",
				reason: "aborted",
				code: "aborted",
				phase: "post_start",
				category: "agent_runtime",
				provenance: "agent_failed",
			},
		},
	],
	[
		"cancelled outcome with a rebindable error code",
		{
			code: "managed_append_identity_mismatch",
			outcome: {
				kind: "failed",
				reason: "cancelled",
				code: "cancelled",
				providerCode: "aborted",
				phase: "post_start",
				category: "agent_runtime",
				provenance: "agent_failed",
			},
		},
	],
] as const) {
	test(`${label} does not rebind a conversation session`, async () => {
		const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
		const logs: string[] = [];
		await harness(port, {}, (line) => logs.push(line));
		enqueue("no-rebind", "work");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		port.fail(first.opRef, "not a poisoned session", detail);
		await eventually(() => manager!.state(KEY) === "idle", "negative terminal failure did not settle");

		expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: first.sessionId });
		expect(database!.inbox.turnRow(first.opRef)).toMatchObject({ state: "done", turn_state: "done" });
		expect(logs.some((line) => line.startsWith("session_reset_after_failed_turn "))).toBe(false);
		enqueue("next", "after negative");
		await manager!.notifyInbound(KEY);
		await eventually(() => port.sends.length === 2, "next message did not dispatch on the kept session");
		expect(port.sends[1]).toMatchObject({ sessionId: "session-e0", text: "after negative" });
		expect(port.binds.map((bind) => bind.epoch)).toEqual([0]);
	});
}

// A submission failure that is not a wedged agent run (that one resets on the
// first failure, see WEDGED_SUBMISSION) resets only when it repeats.
const REPEATABLE_SUBMISSION = {
	code: "internal",
	phase: "submission",
	category: "provider_transport",
	provenance: "agent_failed",
};

test("a provider rate limit names its reset instant and is neither resent nor reset, even at submission", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const notices: string[] = [];
	const logs: string[] = [];
	await harness(port, { failureError: (error) => notices.push(formatFailureNotice(error)) }, (line) => logs.push(line));
	const activeManager = manager;
	const activeDatabase = database;
	if (!activeManager || !activeDatabase) throw new Error("test harness did not initialize");
	enqueue("provider-rate-limit", "work");
	await activeManager.notifyInbound(KEY);
	const first = port.sends[0];
	if (!first) throw new Error("rate-limited turn was not dispatched");
	port.setFailedTurnEvidence(first.sessionId, "provider_rate_limited", 7_501_000);
	const before = Date.now();
	// A submission-phase failure is otherwise resent once; a rate limit would only fail again.
	port.fail(first.opRef, '429 {"type":"error","error":{"type":"rate_limit_error"}}', {
		code: "error",
		outcome: { code: "error", phase: "submission", category: "provider_transport", provenance: "agent_failed" },
	});
	const after = Date.now();
	await eventually(() => activeManager.state(KEY) === "idle", "rate-limit failure did not settle");

	expect(notices).toHaveLength(1);
	const match = /^\[turn failed\] provider_rate_limited: model provider rate limit reached; retry after (\S+)$/.exec(
		notices[0] ?? "",
	);
	expect(match).not.toBeNull();
	const retryAt = Date.parse(match?.[1] ?? "");
	expect(retryAt).toBeGreaterThanOrEqual(before + 7_501_000);
	expect(retryAt).toBeLessThanOrEqual(after + 7_501_000);
	expect(notices.join("\n")).not.toContain("rate_limit_error");
	expect(logs).toContain(`failed_turn_classified origin=${KEY} opRef=${first.opRef} reason=provider_rate_limited`);
	expect(logs.some((line) => line.startsWith("session_reset_after_failed_turn "))).toBe(false);
	expect(port.sends).toHaveLength(1);
	expect(activeDatabase.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: first.sessionId });
	expect(activeDatabase.inbox.turnRow(first.opRef)).toMatchObject({ state: "done", turn_state: "done" });
});

test("two consecutive internal submission failures reset the next inbound to a new epoch", async () => {
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-e${input.epoch}`,
		onSend: (input, scripted) =>
			scripted.fail(input.opRef, "Prompt submission failed.", {
				code: "internal",
				outcome: REPEATABLE_SUBMISSION,
			}),
	});
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));

	const first = await settleFailedInbound(port, "submission-1");
	const second = await settleFailedInbound(port, "submission-2");
	expect(first.sessionId).toBe("session-e0");
	expect(second.sessionId).toBe(first.sessionId);
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
	expect(logs).toContain(
		`session_reset_after_failed_turn origin=${KEY} epoch=0 nextEpoch=1 opRef=${second.opRef} reason=repeated_submission_failure`,
	);

	const third = await settleFailedInbound(port, "submission-3");
	expect(third).toMatchObject({ sessionId: "session-e1", text: "submission-3" });
});

test("an agent-runtime submission failure without startedAt resets its session once after the safe retry", async () => {
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-e${input.epoch}`,
		onSend: (input, scripted) =>
			scripted.fail(input.opRef, "Prompt submission failed.", {
				code: "internal",
				outcome: { code: "internal", phase: "submission", category: "agent_runtime", provenance: "agent_failed" },
				omitStartedAt: true,
			}),
	});
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));

	const first = await settleFailedInbound(port, "submission-1");
	const second = await settleFailedInbound(port, "submission-2");
	expect(first.sessionId).toBe("session-e0");
	expect(second.sessionId).toBe("session-e1");
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
	expect(logs).toContain(
		`session_reset_after_failed_turn origin=${KEY} epoch=0 nextEpoch=1 opRef=${first.opRef} reason=submission_wedged`,
	);
	expect(logs).not.toContain(
		`session_reset_after_failed_turn origin=${KEY} epoch=1 nextEpoch=2 opRef=${second.opRef} reason=submission_wedged`,
	);
	expect(logs.some((line) => line.startsWith("failed_turn_reset_capped ") && line.includes(second.opRef))).toBe(true);

	const third = await settleFailedInbound(port, "submission-3");
	expect(third).toMatchObject({ sessionId: "session-e1", text: "submission-3" });
});

test("a healthy turn clears consecutive internal submission failures", async () => {
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-e${input.epoch}`,
		onSend: (input, scripted) => {
			if (input.text === "healthy") scripted.complete(input.opRef, "healthy reply");
			else
				scripted.fail(input.opRef, "Prompt submission failed.", {
					code: "internal",
					outcome: REPEATABLE_SUBMISSION,
				});
		},
	});
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));
	const activeManager = manager;
	const activeDatabase = database;
	if (!activeManager || !activeDatabase) throw new Error("test harness did not initialize");
	const first = await settleFailedInbound(port, "submission-before-healthy");
	const healthy = "healthy";
	enqueue(healthy, healthy);
	await activeManager.notifyInbound(KEY);
	const successful = port.sends.at(-1);
	if (!successful) throw new Error("healthy turn was not dispatched");
	await eventually(
		() => activeDatabase.inbox.turnRow(successful.opRef)?.turn_state === "done" && activeManager.state(KEY) === "idle",
		"healthy turn did not settle",
	);
	const last = await settleFailedInbound(port, "submission-after-healthy");

	expect(successful.sessionId).toBe(first.sessionId);
	expect(last.sessionId).toBe(first.sessionId);
	expect(activeDatabase.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(logs.some((line) => line.startsWith("session_reset_after_failed_turn "))).toBe(false);
});

test("repeated submission failures bypass the reset cap to recover from stuck sessions (#477)", async () => {
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-e${input.epoch}`,
		onSend: (input, scripted) =>
			scripted.fail(input.opRef, "Prompt submission failed.", {
				code: "internal",
				outcome: REPEATABLE_SUBMISSION,
			}),
	});
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));

	const sends: (typeof port.sends)[number][] = [];
	for (let index = 0; index < 6; index++) sends.push(await settleFailedInbound(port, `stuck-submission-${index + 1}`));

	expect(sends.slice(0, 2).map((send) => send.sessionId)).toEqual(["session-e0", "session-e0"]);
	expect(sends.slice(2, 4).map((send) => send.sessionId)).toEqual(["session-e1", "session-e1"]);
	expect(sends.slice(4, 6).map((send) => send.sessionId)).toEqual(["session-e2", "session-e2"]);
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(3);
	expect(logs.filter((line) => line.startsWith("failed_turn_reset_capped "))).toEqual([]);
});

const SUBMISSION_BUSY = {
	code: "internal",
	outcome: { code: "internal", phase: "submission", category: "agent_runtime", provenance: "agent_failed" },
} as const;

test("#424: a prompt that failed in its submission phase is re-sent once and answered without a failure notice", async () => {
	let sends = 0;
	const port = new ScriptedSessionPort({
		onSend: (input, scripted) => {
			sends++;
			if (sends === 1) scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY);
			else scripted.complete(input.opRef, "answer after retry");
		},
	});
	const failures: string[] = [];
	const terminal: string[] = [];
	const logs: string[] = [];
	await harness(
		port,
		{ failure: (message) => failures.push(message), terminal: (text) => terminal.push(text) },
		(line) => logs.push(line),
	);
	enqueue("busy-1", "hello while busy");
	await manager!.notifyInbound(KEY);
	await eventually(() => terminal.length === 1 && manager!.state(KEY) === "idle", "retried turn was not answered");

	expect(terminal).toEqual(["answer after retry"]);
	expect(failures).toEqual([]);
	expect(port.sends).toHaveLength(2);
	const [first, retry] = port.sends;
	expect(retry!.opRef).not.toBe(first!.opRef);
	expect(retry!.sessionId).toBe(first!.sessionId);
	expect(retry!.text).toBe("hello while busy");
	expect(database!.inbox.turnRow(retry!.opRef)).toMatchObject({ state: "done", turn_state: "done" });
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(logs.filter((line) => line.startsWith("submission_retry "))).toHaveLength(1);
});

test("#968: submission-phase failures retry with bounded backoff before one failure notice", async () => {
	const port = new ScriptedSessionPort({
		onSend: (input, scripted) => scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY),
	});
	const failures: string[] = [];
	const logs: string[] = [];
	await harness(port, { failure: (message) => failures.push(message) }, (line) => logs.push(line));
	const last = await settleFailedInbound(port, "busy-twice");

	expect(port.sends.map((send) => send.text)).toEqual(Array(5).fill("busy-twice"));
	expect(failures).toHaveLength(1);
	expect(logs.filter((line) => line.startsWith("submission_retry "))).toHaveLength(4);
	expect(database!.inbox.turnRow(last.opRef)).toMatchObject({ state: "done", turn_state: "done" });
});

function manualRetryTiming(clock: { now: number }) {
	const timers = new Map<object, { work: () => void; delay: number }>();
	return {
		timers,
		timing: {
			now: () => clock.now,
			setTimeout: (work: () => void, delay: number) => {
				const id = {};
				timers.set(id, { work, delay });
				return id;
			},
			clearTimeout: (id: unknown) => {
				timers.delete(id as object);
			},
		},
	};
}

async function fireNextManualTimer(
	timers: Map<object, { work: () => void; delay: number }>,
	clock: { now: number },
	port: ScriptedSessionPort,
	failures: string[],
) {
	await eventually(() => timers.size > 0 || failures.length > 0, "manual retry timer was not scheduled");
	if (failures.length > 0) return;
	const entry = [...timers.entries()].sort((a, b) => a[1].delay - b[1].delay)[0]!;
	timers.delete(entry[0]);
	const beforeSends = port.sends.length;
	clock.now += entry[1].delay;
	entry[1].work();
	await eventually(() => port.sends.length > beforeSends || failures.length > 0, "manual retry timer did not progress");
}

test("#968: submission retries stop at the deadline and report one failure notice", async () => {
	const clock = { now: 1_000 };
	const { timers, timing } = manualRetryTiming(clock);
	const port = new ScriptedSessionPort({
		onSend: (input, scripted) => {
			clock.now += 31_000;
			scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY);
		},
	});
	const failures: string[] = [];
	await harness(port, { failure: (message) => failures.push(message) }, undefined, { ...timing, now: () => clock.now });
	enqueue("busy-deadline", "busy-deadline");
	await manager!.notifyInbound(KEY);
	for (let step = 0; step < 5 && failures.length === 0; step++)
		await fireNextManualTimer(timers, clock, port, failures);
	await eventually(() => manager!.state(KEY) === "idle" && failures.length === 1, "deadline failure did not settle");

	expect(port.sends).toHaveLength(3);
	expect(failures).toHaveLength(1);
});

test("#968: restart preserves pending submission retry backoff before dispatch", async () => {
	const clock = { now: 1_000 };
	const { timers, timing } = manualRetryTiming(clock);
	let sends = 0;
	const port = new ScriptedSessionPort({
		onSend: (input, scripted) => {
			sends++;
			if (sends === 1) scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY);
			else scripted.complete(input.opRef, "answer after restart");
		},
	});
	const failures: string[] = [];
	const terminal: string[] = [];
	await harness(
		port,
		{ failure: (message) => failures.push(message), terminal: (text) => terminal.push(text) },
		undefined,
		{ ...timing, submissionRetryDelayMs: 5_000 },
	);
	enqueue("restart-backoff", "restart-backoff");
	await manager!.notifyInbound(KEY);
	await eventually(() => timers.size === 1, "retry timer was not scheduled");
	expect(port.sends).toHaveLength(1);
	expect(timers.size).toBe(1);

	await manager!.stop();
	timers.clear();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		submissionRetryDelayMs: 5_000,
		...timing,
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onTerminal: ({ text }) => {
				terminal.push(text);
			},
			onFailure: ({ error }) => {
				failures.push(error.message);
			},
		}),
	});
	await manager.recover();
	await eventually(() => timers.size > 0, "recovery did not arm the persisted retry delay");
	expect(port.sends).toHaveLength(1);
	expect([...timers.values()].map((timer) => timer.delay)).toEqual([5_000]);
	await fireNextManualTimer(timers, clock, port, failures);
	await eventually(() => terminal.length === 1 && manager!.state(KEY) === "idle", "restarted retry did not complete");

	expect(port.sends).toHaveLength(2);
	expect(port.sends[1]!.sendDeadlineAtMs).toBe(61_000);
	expect(terminal).toEqual(["answer after restart"]);
	expect(failures).toEqual([]);
});

test("#968: restart after the submission retry deadline reports one failure without sending", async () => {
	const clock = { now: 1_000 };
	const { timers, timing } = manualRetryTiming(clock);
	const port = new ScriptedSessionPort({
		onSend: (input, scripted) => scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY),
	});
	const failures: string[] = [];
	await harness(port, { failure: (message) => failures.push(message) }, undefined, {
		...timing,
		submissionRetryDelayMs: 5_000,
	});
	enqueue("restart-expired", "restart-expired");
	await manager!.notifyInbound(KEY);
	await eventually(() => timers.size === 1, "expired retry timer was not scheduled");
	expect(port.sends).toHaveLength(1);
	await manager!.stop();
	timers.clear();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		submissionRetryDelayMs: 5_000,
		...timing,
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFailure: ({ error }) => {
				failures.push(error.message);
			},
		}),
	});
	clock.now += 70_000;
	await manager.recover();
	await eventually(() => manager!.state(KEY) === "idle" && failures.length === 1, "expired retry did not report");

	expect(port.sends).toHaveLength(1);
	expect(failures).toEqual([
		"submission_retry_expired: the host stayed busy through the retry deadline; send the request again",
	]);
});

test("#968: expiry failure notice retries after callback rejection without host status", async () => {
	const clock = { now: 1_000 };
	const { timers, timing } = manualRetryTiming(clock);
	const port = new ScriptedSessionPort({
		onSend: (input, scripted) => scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY),
	});
	const failures: string[] = [];
	await harness(port, { failure: (message) => failures.push(message) }, undefined, {
		...timing,
		submissionRetryDelayMs: 5_000,
	});
	enqueue("expiry-notice-retry", "expiry-notice-retry");
	await manager!.notifyInbound(KEY);
	await eventually(() => timers.size === 1, "expired retry timer was not scheduled");
	await manager!.stop();
	timers.clear();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	let noticeAttempts = 0;
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		submissionRetryDelayMs: 5_000,
		...timing,
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFailure: ({ error }) => {
				noticeAttempts++;
				if (noticeAttempts === 1) throw new Error("notice delivery failed");
				failures.push(error.message);
			},
		}),
	});
	clock.now += 70_000;
	await manager.recover();
	await eventually(
		() => manager!.state(KEY) === "idle" && failures.length === 1,
		"expiry notice did not retry after rejection",
	);

	expect(noticeAttempts).toBe(2);
	expect(port.sends).toHaveLength(1);
	expect(failures).toEqual([
		"submission_retry_expired: the host stayed busy through the retry deadline; send the request again",
	]);
});

test("#968: automatic epoch rotation preserves the submission retry deadline and budget and clears metadata after settlement", async () => {
	const clock = { now: 1_000 };
	const { timers, timing } = manualRetryTiming(clock);
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-e${input.epoch}`,
		onSend: (input, scripted) => scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY),
	});
	const failures: string[] = [];
	await harness(port, { failure: (message) => failures.push(message) }, undefined, {
		...timing,
		submissionRetryDelayMs: 5_000,
	});
	enqueue("rotation-retry", "rotation-retry");
	await manager!.notifyInbound(KEY);
	await eventually(() => timers.size === 1, "retry timer was not scheduled");
	expect(port.sends).toHaveLength(1);
	database!.transaction((tx) => database!.bindings.rotateEpoch(tx, KEY));
	for (let step = 0; step < 10 && failures.length === 0; step++)
		await fireNextManualTimer(timers, clock, port, failures);
	await eventually(
		() => manager!.state(KEY) === "idle" && failures.length === 1,
		"rotated submission retry did not settle",
	);

	// Three retries were written before the preserved 60s deadline expired at 61s.
	expect(port.sends).toHaveLength(4);
	expect(failures).toHaveLength(1);
	expect(database!.core.metaGet(`submission_retry_attempt:${KEY}:rotation-retry`)).toBeUndefined();
	expect(database!.core.metaGet(`submission_retry_started_at:${KEY}:rotation-retry`)).toBeUndefined();
	expect(database!.core.metaGet(`submission_retry_next_at:${KEY}:rotation-retry`)).toBeUndefined();
});

test("#968: reset discard clears pending submission retry metadata", async () => {
	const clock = { now: 1_000 };
	const { timers, timing } = manualRetryTiming(clock);
	const port = new ScriptedSessionPort({
		onSend: (input, scripted) => scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY),
	});
	await harness(port, { failure: () => {} }, undefined, { ...timing, submissionRetryDelayMs: 5_000 });
	enqueue("discard-retry", "discard-retry");
	await manager!.notifyInbound(KEY);
	await eventually(() => timers.size === 1, "retry timer was not scheduled");
	expect(database!.core.metaGet(`submission_retry_attempt:${KEY}:discard-retry`)).toBe("1");
	await manager!.reset(KEY, JSON.stringify(ORIGIN), new Date(Date.now() + 60_000).toISOString());

	expect(database!.core.metaGet(`submission_retry_attempt:${KEY}:discard-retry`)).toBeUndefined();
	expect(database!.core.metaGet(`submission_retry_started_at:${KEY}:discard-retry`)).toBeUndefined();
	expect(database!.core.metaGet(`submission_retry_next_at:${KEY}:discard-retry`)).toBeUndefined();
});

for (const rotated of [false, true] as const)
	test(`#989: upgrade recovers durable epoch-scoped submission retry metadata (${rotated ? "epoch-rotated" : "same-epoch"})`, async () => {
		const port = new ScriptedSessionPort({
			onBind: (input) => `session-e${input.epoch}`,
			onSend: (input, scripted) => scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY),
		});
		const failures: string[] = [];
		const logs: string[] = [];
		await harness(port, { failure: (message) => failures.push(message) }, (line) => logs.push(line), {
			submissionRetryDelayMs: 1,
		});
		enqueue("legacy-pending-retry", "legacy-pending-retry");
		// Durable evidence of a prior submission retry from the epoch-scoped
		// metadata format. The shared fresh counter alone is not evidence.
		const startedAt = Date.now();
		database!.core.metaSet(`fresh_turn_attempt:${KEY}:0:legacy-pending-retry`, "1");
		database!.core.metaSet(`submission_retry_attempt:${KEY}:0:legacy-pending-retry`, "1");
		database!.core.metaSet(`submission_retry_started_at:${KEY}:0:legacy-pending-retry`, String(startedAt));
		database!.core.metaSet(`submission_retry_next_at:${KEY}:0:legacy-pending-retry`, String(startedAt));
		if (rotated) database!.transaction((tx) => database!.bindings.rotateEpoch(tx, KEY));
		await manager!.stop();
		database!.close();
		database = await Store.open(join(home, "gateway.db"));
		registerFixtureBindings(port);
		manager = new PersonaSessionManager({
			database,
			port,
			instanceId: "instance-test",
			repo: join(home, "workspace"),
			submissionRetryDelayMs: 1,
			log: (line) => logs.push(line),
			onTurnStart: ({ trigger }) => ({
				text: trigger.body,
				onFailure: ({ error }) => {
					failures.push(error.message);
				},
			}),
		});
		await manager.recover();
		await eventually(
			() => manager!.state(KEY) === "idle" && failures.length === 1,
			"recovered legacy submission retry did not settle",
		);

		// The prior retry consumed one of the four attempts: three more retries plus
		// the pending attempt itself are sent before the single failure notice.
		expect(port.sends).toHaveLength(4);
		expect(port.sends[0]!.sendDeadlineAtMs).toBe(startedAt + 60_000);
		expect(failures).toHaveLength(1);
		expect(logs.some((line) => line.startsWith(`submission_retry_recovered origin=${KEY}`))).toBe(true);
		expect(database!.core.metaGet(`submission_retry_attempt:${KEY}:0:legacy-pending-retry`)).toBeUndefined();
		expect(database!.core.metaGet(`submission_retry_started_at:${KEY}:0:legacy-pending-retry`)).toBeUndefined();
		expect(database!.core.metaGet(`submission_retry_next_at:${KEY}:0:legacy-pending-retry`)).toBeUndefined();
		expect(database!.core.metaGet(`submission_retry_attempt:${KEY}:legacy-pending-retry`)).toBeUndefined();
	});

for (const mode of ["restart", "head-recovery"] as const)
	test(`#989: base-version pre-send retry preserves shared budget without a deadline (${mode})`, async () => {
		const port = new ScriptedSessionPort({
			onBind: (input) => `session-e${input.epoch}`,
			onSend: (input, scripted) => scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY),
		});
		const failures: string[] = [];
		const logs: string[] = [];
		await harness(port, { failure: (message) => failures.push(message) }, (line) => logs.push(line), {
			submissionRetryDelayMs: 1,
		});
		enqueue("legacy-pre-send", "legacy-pre-send");
		// Base-version pre-send retries incremented the same unmarked shared counter.
		database!.core.metaSet(`fresh_turn_attempt:${KEY}:0:legacy-pre-send`, "1");
		if (mode === "restart") {
			await manager!.stop();
			database!.close();
			database = await Store.open(join(home, "gateway.db"));
			registerFixtureBindings(port);
			manager = new PersonaSessionManager({
				database,
				port,
				instanceId: "instance-test",
				repo: join(home, "workspace"),
				submissionRetryDelayMs: 1,
				log: (line) => logs.push(line),
				onTurnStart: ({ trigger }) => ({
					text: trigger.body,
					onFailure: ({ error }) => {
						failures.push(error.message);
					},
				}),
			});
		}
		await manager!.recover();
		await eventually(
			() => manager!.state(KEY) === "idle" && failures.length === 1,
			"pre-send retry recovery did not settle",
		);

		// The shared retry budget was already consumed, so the submission failure
		// is reported without assigning a submission retry or a 60s deadline.
		expect(port.sends).toHaveLength(1);
		expect(port.sends[0]!.sendDeadlineAtMs).toBeUndefined();
		expect(failures).toHaveLength(1);
		expect(logs.some((line) => line.startsWith("submission_retry_recovered"))).toBe(false);
		expect(logs.some((line) => line.startsWith("submission_retry "))).toBe(false);
		expect(database!.core.metaGet(`fresh_turn_attempt:${KEY}:0:legacy-pre-send`)).toBe("1");
		expect(database!.core.metaGet(`submission_retry_attempt:${KEY}:legacy-pre-send`)).toBeUndefined();
		expect(database!.core.metaGet(`submission_retry_started_at:${KEY}:legacy-pre-send`)).toBeUndefined();
	});

test("#989: head pre-send retry provenance is not migrated as submission provenance", async () => {
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-e${input.epoch}`,
		onSend: (input, scripted) => scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY),
	});
	const failures: string[] = [];
	await harness(port, { failure: (message) => failures.push(message) }, undefined, { submissionRetryDelayMs: 1 });
	enqueue("head-pre-send", "head-pre-send");
	database!.core.metaSet(`fresh_turn_attempt:${KEY}:0:head-pre-send`, "1");
	database!.core.metaSet(`fresh_turn_attempt_provenance:${KEY}:0:head-pre-send`, "other");
	await manager!.stop();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		submissionRetryDelayMs: 1,
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onFailure: ({ error }) => {
				failures.push(error.message);
			},
		}),
	});
	await manager.recover();
	await eventually(
		() => manager!.state(KEY) === "idle" && failures.length === 1,
		"head pre-send retry recovery did not settle",
	);

	expect(port.sends).toHaveLength(1);
	expect(port.sends[0]!.sendDeadlineAtMs).toBeUndefined();
	expect(failures).toHaveLength(1);
	expect(database!.core.metaGet(`fresh_turn_attempt_provenance:${KEY}:0:head-pre-send`)).toBe("other");
	expect(database!.core.metaGet(`submission_retry_attempt:${KEY}:head-pre-send`)).toBeUndefined();
});

for (const restart of [false, true] as const)
	test(`#989: non-submission retry preserves shared budget across epoch rotation before submission failure (restart=${restart})`, async () => {
		const clock = { now: 1_000 };
		const { timers, timing } = manualRetryTiming(clock);
		class RotatingModelFailurePort extends ScriptedSessionPort {
			modelAttempts = 0;

			constructor() {
				super({
					onBind: (input) => `session-e${input.epoch}`,
					onSend: (input, scripted) => scripted.fail(input.opRef, "Prompt submission failed.", SUBMISSION_BUSY),
				});
			}

			override async setModel(input: Parameters<ScriptedSessionPort["setModel"]>[0]) {
				this.modelAttempts++;
				if (this.modelAttempts === 1)
					throw new GjcCliError("gjc sdk model.set reported failure: session_unavailable", 0, "", {
						code: "session_unavailable",
						message: `SDK session ${input.sessionId} is unavailable through the session Router.`,
					});
				return await super.setModel(input);
			}
		}
		const port = new RotatingModelFailurePort();
		const failures: string[] = [];
		const logs: string[] = [];
		await harness(
			port,
			{ failure: (message) => failures.push(message), effectiveModel: "openai/gpt-5.6-sol" },
			(line) => logs.push(line),
			{ ...timing, submissionRetryDelayMs: 5_000 },
		);
		enqueue("rotation-budget", "rotation-budget");
		await manager!.notifyInbound(KEY);
		await eventually(() => timers.size === 1, "epoch-rotating retry timer was not scheduled");
		expect(port.sends).toHaveLength(0);
		expect(port.modelAttempts).toBe(1);
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
		expect(database!.core.metaGet(`fresh_turn_attempt_total:${KEY}:rotation-budget`)).toBe("1");
		expect(database!.core.metaGet(`fresh_turn_attempt_provenance:${KEY}:0:rotation-budget`)).toBe("other");

		if (restart) {
			await manager!.stop();
			timers.clear();
			database!.close();
			database = await Store.open(join(home, "gateway.db"));
			registerFixtureBindings(port);
			manager = new PersonaSessionManager({
				database,
				port,
				instanceId: "instance-test",
				repo: join(home, "workspace"),
				submissionRetryDelayMs: 5_000,
				...timing,
				log: (line) => logs.push(line),
				onTurnStart: ({ trigger }) => ({
					text: trigger.body,
					effectiveModel: "openai/gpt-5.6-sol",
					onFailure: ({ error }) => {
						failures.push(error.message);
					},
				}),
			});
			await manager.recover();
		} else {
			await fireNextManualTimer(timers, clock, port, failures);
		}
		await eventually(
			() => manager!.state(KEY) === "idle" && failures.length === 1,
			"submission failure after epoch rotation did not settle",
		);

		// The non-submission retry consumed shared budget, so the submission failure
		// is reported without assigning a submission retry or a 60s deadline.
		expect(port.sends).toHaveLength(1);
		expect(port.modelAttempts).toBe(2);
		expect(port.sends[0]!.sendDeadlineAtMs).toBeUndefined();
		expect(failures).toHaveLength(1);
		expect(logs.some((line) => line.startsWith("submission_retry "))).toBe(false);
		expect(database!.core.metaGet(`submission_retry_attempt:${KEY}:rotation-budget`)).toBeUndefined();
		expect(database!.core.metaGet(`fresh_turn_attempt_total:${KEY}:rotation-budget`)).toBeUndefined();
		expect(database!.core.metaGet(`fresh_turn_attempt:${KEY}:0:rotation-budget`)).toBe("1");
	});

test("#424: a failure outside the submission phase is reported without a re-send", async () => {
	const port = new ScriptedSessionPort({
		onSend: (input, scripted) =>
			scripted.fail(input.opRef, "model error", {
				code: "internal",
				outcome: { code: "internal", phase: "model", category: "agent_runtime", provenance: "agent_failed" },
			}),
	});
	const failures: string[] = [];
	await harness(port, { failure: (message) => failures.push(message) });
	await settleFailedInbound(port, "model-failure");

	expect(port.sends).toHaveLength(1);
	expect(failures).toHaveLength(1);
});

for (const restart of [false, true])
	test(`origin reset cap stops repeated fresh-session failures (restart=${restart})`, async () => {
		const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
		const failures: string[] = [];
		await harness(port, { failure: (message) => failures.push(message) });
		enqueue("first", "first failed message");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		port.setFailedTurnEvidence(first.sessionId, "unsupported_input_status");
		port.fail(first.opRef);
		await eventually(() => manager!.state(KEY) === "idle", "first reset did not settle");
		if (restart) {
			await manager!.stop();
			database!.close();
			database = await Store.open(join(home, "gateway.db"));
			registerFixtureBindings(port);
			manager = new PersonaSessionManager({
				database,
				port,
				instanceId: "instance-test",
				repo: join(home, "workspace"),
				onTurnStart: ({ trigger }) => ({
					text: trigger.body,
					onFailure: ({ error }) => {
						failures.push(error.message);
					},
				}),
			});
			await manager.recover();
			expect(port.sends).toHaveLength(1);
		}
		enqueue("second", "different failed message");
		await manager!.notifyInbound(KEY);
		const second = port.sends[1]!;
		port.setFailedTurnEvidence(second.sessionId, "unsupported_input_status");
		port.fail(second.opRef, "second failure");
		await eventually(() => manager!.state(KEY) === "idle", "capped failure did not settle");
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
		expect(port.sends).toHaveLength(2);
		expect(failures[1]).toBe("second failure");
		expect(database!.inbox.turnRow(second.opRef)?.turn_state).toBe("done");
	});

for (const held of [false, true])
	test(`reset preserves steer attribution and unrelated pending input (held=${held})`, async () => {
		const port = new ScriptedSessionPort({
			onBind: (input) => `session-e${input.epoch}`,
			onSteer: () => {
				if (held) throw new Error("unknown transport outcome");
			},
		});
		await harness(port);
		enqueue("failed", "original");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		enqueue("steer", "additional accepted or uncertain work");
		await manager!.notifyInbound(KEY);
		enqueue("pending", "unrelated next input");
		port.setFailedTurnEvidence(first.sessionId, "unsupported_input_status");
		port.fail(first.opRef);
		await eventually(() => port.sends.length === 2, "pending input was not dispatched after reset");
		await manager!.tick(KEY);
		expect(port.sends.map((send) => send.text)).toEqual(["original", "unrelated next input"]);
		expect(port.sends[1]!.sessionId).toBe("session-e1");
		expect(database!.inbox.turnRows(first.opRef).find((row) => row.message_id === "steer")).toMatchObject({
			turn_role: "steer",
			turn_op_ref: first.opRef,
			turn_state: held ? "bound" : "done",
		});
		if (held) expect(database!.inbox.steersHeld(first.opRef).map((row) => row.message_id)).toEqual(["steer"]);
	});

for (const evidence of ["missing", "throws"] as const)
	test(`429 never resets with ${evidence} evidence`, async () => {
		class MissingEvidencePort extends ScriptedSessionPort {
			override async failedTurnEvidence(input: Parameters<ScriptedSessionPort["failedTurnEvidence"]>[0]) {
				if (evidence === "throws") throw new Error("unavailable diagnostics");
				return super.failedTurnEvidence(input);
			}
		}
		const port = new MissingEvidencePort();
		const failures: string[] = [];
		await harness(port, { failure: (message) => failures.push(message) });
		enqueue("rate-limit", "original");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		port.fail(first.opRef, "429 rate limited");
		await eventually(() => manager!.state(KEY) === "idle", "ordinary failure did not settle");
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
		expect(port.sends).toHaveLength(1);
		expect(failures).toEqual(["429 rate limited"]);
	});

const WEDGED_SUBMISSION = {
	phase: "submission",
	provenance: "agent_failed",
	category: "agent_runtime",
	providerCode: "internal",
};

test("a wedged submission resets the next binding once without transcript evidence", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	// gjc reports a never-started prompt without startedAt.
	port.omitStartedAt = true;
	const failures: string[] = [];
	const logs: string[] = [];
	await harness(port, { failure: (message) => failures.push(message) }, (line) => logs.push(line));
	enqueue("wedged", "first");
	await manager!.notifyInbound(KEY);
	port.fail(port.sends[0]!.opRef, "Prompt submission failed.", { code: "internal", outcome: WEDGED_SUBMISSION });
	// Bounded retries re-send on the same session until exhausted; only then may a wedge reset.
	for (let attempt = 1; attempt < 5; attempt++) {
		await eventually(() => port.sends.length === attempt + 1, "wedged submission was not re-sent");
		expect(port.sends[attempt]).toMatchObject({ text: "first", sessionId: "session-e0" });
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
		expect(failures).toEqual([]);
		port.fail(port.sends[attempt]!.opRef, "Prompt submission failed.", {
			code: "internal",
			outcome: WEDGED_SUBMISSION,
		});
	}
	await eventually(() => manager!.state(KEY) === "idle", "wedged submission did not settle");
	expect(port.failureEvidenceProbes).toEqual([]);
	expect(failures).toEqual(["internal: Prompt submission failed."]);
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
	expect(logs.some((line) => line.includes("reason=submission_wedged"))).toBe(true);
	enqueue("next", "second");
	await manager!.notifyInbound(KEY);
	expect(port.sends).toHaveLength(6);
	expect(port.sends.slice(0, 5).map((send) => send.text)).toEqual(Array(5).fill("first"));
	expect(port.sends[5]).toMatchObject({ text: "second", sessionId: "session-e1" });
	// The cap holds until a healthy turn: a second wedge on the fresh session stays put.
	port.fail(port.sends[5]!.opRef, "Prompt submission failed.", { code: "internal", outcome: WEDGED_SUBMISSION });
	for (let attempt = 6; attempt < 10; attempt++) {
		await eventually(() => port.sends.length === attempt + 1, "capped wedge was not re-sent");
		port.fail(port.sends[attempt]!.opRef, "Prompt submission failed.", {
			code: "internal",
			outcome: WEDGED_SUBMISSION,
		});
	}
	await eventually(() => manager!.state(KEY) === "idle", "capped wedge did not settle");
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
});

for (const [label, detail] of [
	["aborted submission", { code: "aborted", outcome: { ...WEDGED_SUBMISSION, providerCode: "aborted" } }],
	[
		"provider transport submission",
		{ code: "provider_down", outcome: { ...WEDGED_SUBMISSION, category: "provider_transport" } },
	],
	["post-start agent failure", { code: "internal", outcome: { ...WEDGED_SUBMISSION, phase: "post_start" } }],
] as const)
	test(`${label} never resets without transcript evidence`, async () => {
		const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
		await harness(port);
		enqueue("kept", "original");
		await manager!.notifyInbound(KEY);
		port.fail(port.sends[0]!.opRef, "failed", detail);
		// A submission-phase failure is re-sent with bounded retries (#424/#968).
		if (detail.outcome.phase === "submission") {
			for (let attempt = 1; attempt < 5; attempt++) {
				await eventually(() => port.sends.length === attempt + 1, "submission failure was not re-sent");
				port.fail(port.sends[attempt]!.opRef, "failed", detail);
			}
		}
		await eventually(() => manager!.state(KEY) === "idle", "failure did not settle");
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	});

for (const missing of ["start", "terminal", "nan", "reversed", "future", "op-ref"] as const)
	test(`reset rejects untrustworthy ${missing} status coordinates`, async () => {
		class InvalidStatusPort extends ScriptedSessionPort {
			override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
				const report = await super.status(input);
				if (report.status.status !== "failed") return report;
				return {
					...report,
					operationRef: missing === "op-ref" ? "other-op" : report.operationRef,
					status: {
						...report.status,
						startedAt: missing === "start" ? undefined : missing === "nan" ? Number.NaN : report.status.startedAt,
						terminalAt:
							missing === "terminal"
								? undefined
								: missing === "reversed"
									? 1
									: missing === "future"
										? Date.now() + 60_000
										: report.status.terminalAt,
					},
				};
			}
		}
		const port = new InvalidStatusPort();
		await harness(port);
		enqueue("invalid-status", "fail closed");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		port.setFailedTurnEvidence(first.sessionId, "unsupported_input_status");
		port.fail(first.opRef);
		await eventually(() => manager!.state(KEY) === "idle", "failure did not settle");
		expect(port.failureEvidenceProbes).toEqual([]);
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	});

test("retired exact failure never resets the replacement binding", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	await harness(port);
	enqueue("old", "old");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	await manager!.reset(KEY, JSON.stringify(ORIGIN));
	enqueue("current", "current");
	await manager!.notifyInbound(KEY);
	port.setFailedTurnEvidence(first.sessionId, "unsupported_input_status");
	port.fail(first.opRef);
	await manager!.tick(KEY);
	expect(port.failureEvidenceProbes).toEqual([]);
	expect(port.sends.map((send) => send.text)).toEqual(["old", "current"]);
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
});

test("/new with nothing in flight ends the previous session's host at once", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	await harness(port, undefined, (line) => logs.push(line));
	enqueue("first", "first");
	await manager!.notifyInbound(KEY);
	port.complete(port.sends[0]!.opRef, "answered");
	await manager!.tick(KEY);
	expect(port.closes).toEqual([]);
	// Idle now. /new rotates the epoch; the old host has no reason to live.
	await manager!.reset(KEY, JSON.stringify(ORIGIN));
	await manager!.tick(KEY);
	// The just-completed turn is still tracked as retired at /new time, so the
	// host is ended by that turn's reconcile rather than by reset() itself -
	// either way, exactly once, and only after nothing can still need it.
	expect(logs.filter((l) => l.includes("retired_session_host") && l.includes("outcome=terminated"))).toHaveLength(1);
	expect(port.closes.map((c) => c.sessionId)).toEqual(["session-e0"]);
	// The replacement is untouched and answers the next message.
	enqueue("second", "second");
	await manager!.notifyInbound(KEY);
	expect(port.sends.at(-1)?.sessionId).toBe("session-e1");
	expect(port.closes).toHaveLength(1);
});

test("#41: ending a retired host that still runs an async sub-lane leaves a jobs-lost record naming it", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	await harness(port, undefined, (line) => logs.push(line));
	enqueue("review", "start a background review");
	await manager!.notifyInbound(KEY);
	// The turn ends normally while the sub-lane it started keeps running in the host.
	port.hostJobs.set("session-e0", [{ id: "0-ArchitectReview", type: "task", label: "review #61" }]);
	port.complete(port.sends[0]!.opRef, "started the review");
	await manager!.tick(KEY);
	await manager!.reset(KEY, JSON.stringify(ORIGIN));
	await manager!.tick(KEY);
	expect(port.closes.map((c) => c.sessionId)).toEqual(["session-e0"]);
	const lost = logs.filter((l) => l.startsWith("retired_session_host_jobs_lost"));
	expect(lost).toHaveLength(1);
	expect(lost[0]).toContain("session=session-e0");
	expect(lost[0]).toContain("count=1");
	expect(lost[0]).toContain("task:0-ArchitectReview:review #61");
});

test("#41: an unreadable job list is recorded as unknown, never as no jobs", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	await harness(port, undefined, (line) => logs.push(line));
	enqueue("first", "first");
	await manager!.notifyInbound(KEY);
	port.hostJobs.set("session-e0", new Error("broker_unavailable"));
	port.complete(port.sends[0]!.opRef, "answered");
	await manager!.tick(KEY);
	await manager!.reset(KEY, JSON.stringify(ORIGIN));
	await manager!.tick(KEY);
	const lost = logs.filter((l) => l.startsWith("retired_session_host_jobs_lost"));
	expect(lost).toHaveLength(1);
	expect(lost[0]).toContain("count=unknown");
	expect(lost[0]).toContain("broker_unavailable");
});

test("#41: a retired host with no running jobs ends without a jobs-lost record", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	await harness(port, undefined, (line) => logs.push(line));
	enqueue("first", "first");
	await manager!.notifyInbound(KEY);
	port.complete(port.sends[0]!.opRef, "answered");
	await manager!.tick(KEY);
	await manager!.reset(KEY, JSON.stringify(ORIGIN));
	await manager!.tick(KEY);
	expect(port.closes.map((c) => c.sessionId)).toEqual(["session-e0"]);
	expect(logs.some((l) => l.startsWith("retired_session_host_jobs_lost"))).toBe(false);
});

test("/new with a turn in flight ends the old host only after that turn is reconciled", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs2: string[] = [];
	await harness(port, undefined, (line) => logs2.push(line));
	enqueue("slow", "slow");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	await manager!.reset(KEY, JSON.stringify(ORIGIN));
	await manager!.tick(KEY);
	// The retired turn may still deliver its answer: the host must stay up for it.
	expect(port.closes).toEqual([]);
	port.complete(first.opRef, "late answer");
	for (let i = 0; i < 4; i++) await manager!.tick(KEY);
	expect(port.closes.map((c) => c.sessionId)).toEqual(["session-e0"]);
});

for (const restart of [false, true])
	for (const code of ["session_unavailable", "endpoint_stale", "not_found"] as const)
		test(`post-admission endpoint loss retains native operation (restart=${restart}, code=${code})`, async () => {
			class AdmissionThenLossPort extends ScriptedSessionPort {
				unknown = true;
				terminations = 0;
				override async send(input: Parameters<ScriptedSessionPort["send"]>[0]) {
					const receipt = await super.send(input);
					if (this.sends.length === 1)
						throw new GjcCliError("gjc sdk turn.prompt reported failure", 0, "", {
							code,
							message: "Broker endpoint lost after native admission.",
						});
					return receipt;
				}
				override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
					const report = await super.status(input);
					return this.unknown ? { ...report, status: { status: "unknown" as const }, summaryCompleted: false } : report;
				}
				override async terminateHost(input: Parameters<ScriptedSessionPort["terminateHost"]>[0]) {
					this.terminations++;
					return await super.terminateHost(input);
				}
				async nativeStatus(input: Parameters<ScriptedSessionPort["status"]>[0]) {
					return await super.status(input);
				}
			}
			const port = new AdmissionThenLossPort({ onBind: (input) => `session-e${input.epoch}` });
			const terminal: string[] = [];
			const failures: string[] = [];
			await harness(port, { terminal: (text) => terminal.push(text), failure: (text) => failures.push(text) });
			enqueue("admitted", "execute exactly once");
			await manager!.notifyInbound(KEY);
			const first = port.sends[0]!;
			if (restart) {
				await manager!.stop();
				database!.close();
				database = await Store.open(join(home, "gateway.db"));
				registerFixtureBindings(port);
				manager = new PersonaSessionManager({
					database,
					port,
					instanceId: "instance-test",
					repo: join(home, "workspace"),
					onTurnStart: ({ trigger }) => ({
						text: trigger.body,
						onTerminal: ({ text }) => {
							terminal.push(text);
						},
						onFailure: ({ error }) => {
							failures.push(error.message);
						},
					}),
				});
			}
			enqueue("admitted-queued", "remain queued", "lane_report");
			await manager!.notifyInbound(KEY);
			for (let sweep = 0; sweep < 3; sweep++) {
				await manager!.recover();
				await manager!.tick(KEY);
			}
			expect(
				(await port.nativeStatus({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef }))
					.status.status,
			).toBe("in_flight");
			expect(database!.inbox.turnRow(first.opRef)).toMatchObject({
				state: "pending",
				turn_state: "bound",
				turn_op_ref: first.opRef,
				bound_session_id: first.sessionId,
				turn_epoch: 0,
				terminal_delivery_id: null,
			});
			expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: first.sessionId });
			expect(port.sends).toHaveLength(1);
			expect(port.binds).toHaveLength(1);
			expect(port.resumes).toHaveLength(0);
			expect(port.closes).toHaveLength(0);
			expect(port.terminations).toBe(0);
			expect(terminal).toEqual([]);
			expect(failures).toEqual([]);
			port.unknown = false;
			port.complete(first.opRef, "exact admitted native result");
			await manager!.recover();
			await manager!.tick(KEY);
			await eventually(
				() => database!.inbox.turnRow(first.opRef)?.turn_state === "done",
				"admitted native terminal did not settle",
			);
			await manager!.recover();
			await manager!.tick(KEY);
			expect(terminal).toEqual(["exact admitted native result"]);
			expect(failures).toEqual([]);
			expect(port.sends.filter((send) => send.opRef === first.opRef)).toHaveLength(1);
			expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
		});

/** Structured prompt-command error used to exercise the ambiguous post-send path. */
function sessionNotFound(): GjcCliError {
	return new GjcCliError("gjc sdk turn.prompt reported failure", 0, "", {
		code: "session_not_found",
		message: "The broker does not know this session.",
	});
}

for (const acceptedBeforeError of [false, true] as const)
	test(`structured session_not_found after send stays ambiguous (acceptedBeforeError=${acceptedBeforeError})`, async () => {
		const acceptedPrompts: string[] = [];
		class StructuredSessionNotFoundPort extends ScriptedSessionPort {
			rejectStructuredNotFound = false;

			override async send(input: Parameters<ScriptedSessionPort["send"]>[0]) {
				if (this.rejectStructuredNotFound && input.text === "possibly accepted") {
					if (acceptedBeforeError) await super.send(input);
					else {
						this.sendAttempts.push(input);
						input.beforeWrite?.();
					}
					throw sessionNotFound();
				}
				return await super.send(input);
			}
		}
		const port = new StructuredSessionNotFoundPort({
			onBind: (input) => `session-e${input.epoch}`,
			onSend: (input) => {
				if (input.text === "possibly accepted") acceptedPrompts.push(input.text);
			},
		});
		const logs: string[] = [];
		await harness(port, {}, (line) => logs.push(line));
		await establishStoredSession(port, `seed-session-not-found-${acceptedBeforeError}`);
		port.rejectStructuredNotFound = true;
		const recoveryCalls = trackRecoveryCalls();
		const text = "possibly accepted";
		enqueue(`session-not-found-${acceptedBeforeError}`, text);
		await manager!.notifyInbound(KEY);
		if (acceptedBeforeError)
			await eventually(() => acceptedPrompts.length === 1, "accepted prompt was not recorded before the command error");

		const attempted = port.sendAttempts.filter((attempt) => attempt.text === text);
		expect(attempted).toHaveLength(1);
		expect(port.sends.filter((send) => send.text === text)).toHaveLength(acceptedBeforeError ? 1 : 0);
		expect(acceptedPrompts).toHaveLength(acceptedBeforeError ? 1 : 0);
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
		expect(port.binds).toHaveLength(1);
		expect(recoveryCalls()).toBe(0);
		expect(logs.some((line) => line.startsWith("persona_send_ambiguous") && line.includes(attempted[0]!.opRef))).toBe(
			true,
		);
		expect(logs.some((line) => line.startsWith("send_session_disowned action=inline_rebind"))).toBe(false);
		expect(database!.inbox.turnRow(attempted[0]!.opRef)?.turn_state).toBe(acceptedBeforeError ? "accepted" : "bound");
	});

for (const proof of [
	{ name: "broker reports not live", result: { live: false, disowned: false } },
	{ name: "broker reports disowned", result: { live: undefined, disowned: true } },
])
	test(`plain tail attach failure rebinds the stored session when ${proof.name}`, async () => {
		class LivenessProvenAttachPort extends ScriptedSessionPort {
			storedSessionId: string | undefined;

			override async attachTail(input: Parameters<ScriptedSessionPort["attachTail"]>[0]) {
				if (input.sessionId === this.storedSessionId) throw new Error("host hello did not arrive");
				return await super.attachTail(input);
			}

			override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
				if (input.sessionId === this.storedSessionId) return proof.result;
				return await super.liveness(input);
			}
		}
		const port = new LivenessProvenAttachPort({ onBind: (input) => `session-e${input.epoch}` });
		const logs: string[] = [];
		await harness(port, {}, (line) => logs.push(line));
		const stored = await establishStoredSession(port, `attach-${proof.name.replaceAll(" ", "-")}`);
		for (const tail of port.tailsOf(stored.sessionId)) await tail.close();
		port.storedSessionId = stored.sessionId;
		const recoveryCalls = trackRecoveryCalls();
		enqueue(`retry-${proof.name.replaceAll(" ", "-")}`, "one delivery");
		await manager!.notifyInbound(KEY);
		await eventually(() => port.sends.length === 2, "liveness-proven dead binding did not dispatch on replacement");

		expect(port.sends[1]).toMatchObject({ sessionId: "session-e1", text: "one delivery" });
		expect(
			port.sendAttempts.filter((attempt) => attempt.text === "one delivery").map((attempt) => attempt.sessionId),
		).toEqual(["session-e1"]);
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
		expect(recoveryCalls()).toBe(0);
		expect(logs.some((line) => line.startsWith("recovery_requeue_unaccepted"))).toBe(false);
		expect(
			logs.some(
				(line) =>
					line.startsWith("send_session_disowned action=inline_rebind stage=attach") && line.includes("nextEpoch=1"),
			),
		).toBe(true);
	});

for (const behavior of ["no_probe", "live", "unknown", "failed_probe", "attach_authority", "probe_authority"] as const)
	test(`plain tail attach failure does not rebind without broker proof (${behavior})`, async () => {
		class UnprovenAttachPort extends ScriptedSessionPort {
			storedSessionId: string | undefined;

			override async attachTail(input: Parameters<ScriptedSessionPort["attachTail"]>[0]) {
				if (input.sessionId === this.storedSessionId) {
					if (behavior === "attach_authority") throw new BrokerAuthorityError("authority_mismatch");
					throw new Error("host hello did not arrive");
				}
				return await super.attachTail(input);
			}

			override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
				if (input.sessionId === this.storedSessionId) {
					if (behavior === "failed_probe") throw new Error("liveness transport failed");
					if (behavior === "probe_authority") throw new BrokerAuthorityError("authority_mismatch");
					if (behavior === "live") return { live: true, disowned: false };
					return { live: undefined, disowned: false };
				}
				return await super.liveness(input);
			}
		}
		const port = new UnprovenAttachPort({ onBind: (input) => `session-e${input.epoch}` });
		const logs: string[] = [];
		await harness(port, {}, (line) => logs.push(line));
		const stored = await establishStoredSession(port, `unproven-${behavior}`);
		for (const tail of port.tailsOf(stored.sessionId)) await tail.close();
		port.storedSessionId = stored.sessionId;
		if (behavior === "no_probe") Object.defineProperty(port, "liveness", { value: undefined });
		enqueue(`unproven-retry-${behavior}`, "do not replay");
		const failure = await manager!.notifyInbound(KEY).catch((error: unknown) => error);

		if (behavior === "attach_authority" || behavior === "probe_authority")
			expect(failure).toBeInstanceOf(BrokerAuthorityError);
		else {
			// No prompt was sent (#675): the trigger returns to pending for a backoff retry.
			expect(failure).toBeUndefined();
			expect(database!.inbox.pendingOldest(KEY)).toMatchObject({
				message_id: `unproven-retry-${behavior}`,
				turn_state: null,
			});
			expect(logs.some((line) => line.startsWith("send_pre_send_requeue stage=attach"))).toBe(true);
		}
		expect(port.sends).toHaveLength(1);
		expect(port.binds).toHaveLength(1);
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
		expect(logs.some((line) => line.startsWith("send_session_disowned action=inline_rebind"))).toBe(false);
	});

test("session_not_found text without the broker error code remains ambiguous and is never replayed", async () => {
	class AmbiguousSessionTextPort extends ScriptedSessionPort {
		rejectAmbiguous = false;

		override async send(input: Parameters<ScriptedSessionPort["send"]>[0]) {
			if (!this.rejectAmbiguous) return await super.send(input);
			this.sendAttempts.push(input);
			input.beforeWrite?.();
			throw new GjcCliError("turn.prompt failed: session_not_found", 0, "", { code: "timeout" });
		}
	}
	const port = new AmbiguousSessionTextPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));
	enqueue("ambiguous-session-seed", "seed turn");
	await manager!.notifyInbound(KEY);
	const stored = port.sends[0]!;
	port.complete(stored.opRef, "seed answer");
	await manager!.tick(KEY);
	await eventually(() => database!.inbox.turnRow(stored.opRef)?.turn_state === "done", "seed turn did not settle");
	port.rejectAmbiguous = true;
	enqueue("ambiguous-session-text", "do not duplicate");
	await manager!.notifyInbound(KEY);

	expect(port.sendAttempts).toHaveLength(2);
	expect(port.sends).toHaveLength(1);
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(logs.some((line) => line.startsWith("persona_send_ambiguous"))).toBe(true);
	expect(logs.some((line) => line.startsWith("send_session_disowned action=inline_rebind"))).toBe(false);
});

for (const authorityFailure of ["direct", "probe"] as const)
	test(`stale held steer propagates BrokerAuthorityError from ${authorityFailure}`, async () => {
		let mode: "initial" | "direct" | "probe" = "initial";
		class AuthorityFailurePort extends ScriptedSessionPort {
			override async steer(input: Parameters<ScriptedSessionPort["steer"]>[0]) {
				this.steers.push(input);
				if (mode === "direct") throw new BrokerAuthorityError("authority_mismatch");
				throw new Error("unknown transport outcome");
			}

			override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
				if (mode === "probe") throw new BrokerAuthorityError("authority_mismatch");
				return await super.liveness(input);
			}
		}
		const port = new AuthorityFailurePort({ onBind: (input) => `session-e${input.epoch}` });
		await harness(port);
		enqueue(`held-steer-authority-${authorityFailure}`, "original");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		enqueue(`held-steer-${authorityFailure}`, "uncertain steer");
		await manager!.notifyInbound(KEY);
		expect(database!.inbox.steersHeld(first.opRef).map((row) => row.message_id)).toEqual([
			`held-steer-${authorityFailure}`,
		]);

		port.complete(first.opRef, "answer");
		await manager!.tick(KEY);
		await eventually(
			() => database!.inbox.turnRow(first.opRef)?.turn_state === "done",
			"trigger did not become terminal before the stale steer replay",
		);
		mode = authorityFailure;
		const priorSteers = port.steers.length;
		const failure = await manager!.tick(KEY).catch((error: unknown) => error);

		expect(failure).toBeInstanceOf(BrokerAuthorityError);
		expect(port.steers).toHaveLength(priorSteers + 1);
		expect(port.sends).toHaveLength(1);
		expect(port.binds).toHaveLength(1);
		expect(database!.inbox.steersHeld(first.opRef).map((row) => row.message_id)).toEqual([
			`held-steer-${authorityFailure}`,
		]);
	});

for (const exact of [false, true])
	test(`recovered failed terminal grace never resends its trigger (exact=${exact})`, async () => {
		const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
		await harness(port);
		enqueue("recover", "original");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		await manager!.stop();
		port.seedOperation(first.opRef, first.sessionId, "failed");
		let attaches = 0;
		port.attachTail = async () => {
			attaches++;
			throw new Error("protocol_error: terminal recovery must not attach");
		};
		if (exact) port.setFailedTurnEvidence(first.sessionId, "unsupported_input_status");
		manager = new PersonaSessionManager({
			database: database!,
			port,
			instanceId: "instance-test",
			repo: join(home, "workspace"),
		});
		await manager.recover();
		await manager.tick(KEY);
		await eventually(() => manager!.state(KEY) === "idle", "recovered terminal did not settle");
		expect(port.sends).toHaveLength(1);
		expect(attaches).toBe(0);
		expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(exact ? 1 : 0);
	});

for (const resetBy of ["healthy", "new"] as const)
	test(`${resetBy} clears the consecutive origin cap`, async () => {
		const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
		await harness(port);
		enqueue("failed-1", "first");
		await manager!.notifyInbound(KEY);
		port.setFailedTurnEvidence(port.sends[0]!.sessionId, "unsupported_input_status");
		port.fail(port.sends[0]!.opRef);
		await eventually(() => manager!.state(KEY) === "idle", "first reset incomplete");
		if (resetBy === "healthy") {
			enqueue("healthy", "healthy");
			await manager!.notifyInbound(KEY);
			port.complete(port.sends[1]!.opRef, "healthy answer");
			await eventually(() => manager!.state(KEY) === "idle", "healthy completion incomplete");
		} else await manager!.reset(KEY, JSON.stringify(ORIGIN));
		const before = database!.bindings.getSessionRecord(KEY)!.epoch;
		enqueue("failed-2", "second");
		await manager!.notifyInbound(KEY);
		const last = port.sends.at(-1)!;
		port.setFailedTurnEvidence(last.sessionId, "unsupported_input_status");
		port.fail(last.opRef);
		await eventually(() => manager!.state(KEY) === "idle", "second failure incomplete");
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(before + 1);
	});

for (const stop of ["cancelled", "refusal"] as const)
	test(`${stop} terminal does not clear the origin reset cap`, async () => {
		class StopPort extends ScriptedSessionPort {
			override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
				const report = await super.status(input);
				return report.status.status === "terminal_ok"
					? { ...report, status: { ...report.status, outcome: { reason: stop } } }
					: report;
			}
		}
		const port = new StopPort({ onBind: (input) => `session-e${input.epoch}` });
		await harness(port);
		enqueue("first", "first");
		await manager!.notifyInbound(KEY);
		port.setFailedTurnEvidence(port.sends[0]!.sessionId, "unsupported_input_status");
		port.fail(port.sends[0]!.opRef);
		await eventually(() => manager!.state(KEY) === "idle", "initial failure incomplete");
		enqueue("stopped", "stopped");
		await manager!.notifyInbound(KEY);
		port.complete(port.sends[1]!.opRef, "stopped output");
		await eventually(() => manager!.state(KEY) === "idle", "stopped completion incomplete");
		enqueue("third", "third");
		await manager!.notifyInbound(KEY);
		port.setFailedTurnEvidence(port.sends[2]!.sessionId, "unsupported_input_status");
		port.fail(port.sends[2]!.opRef);
		await eventually(() => manager!.state(KEY) === "idle", "capped failure incomplete");
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
	});

test("broker generation change during evidence lookup fences reset", async () => {
	let generation = 0;
	class GenerationPort extends ScriptedSessionPort {
		override async failedTurnEvidence(input: Parameters<ScriptedSessionPort["failedTurnEvidence"]>[0]) {
			const evidence = await super.failedTurnEvidence(input);
			generation++;
			return evidence;
		}
	}
	const port = new GenerationPort();
	await harness(port, {}, undefined, { brokerGeneration: () => generation });
	enqueue("generation", "fenced");
	await manager!.notifyInbound(KEY);
	port.setFailedTurnEvidence(port.sends[0]!.sessionId, "unsupported_input_status");
	port.fail(port.sends[0]!.opRef);
	await eventually(() => manager!.state(KEY) === "idle", "failure incomplete");
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
});

for (const value of ["1", "garbage", "-1", ""])
	test(`malformed or spent origin cap ${JSON.stringify(value)} denies atomic reset`, async () => {
		const port = new ScriptedSessionPort();
		await harness(port);
		enqueue("cap", "original");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		const key = `failed-turn-reset-cap:${createHash("sha256")
			.update(JSON.stringify([KEY]))
			.digest("hex")}`;
		database!.core.metaSet(key, value);
		const before = database!.inbox.turnRow(first.opRef);
		expect(
			database!.transaction((tx) =>
				resetFailedTurn(database!, tx, {
					originKey: KEY,
					epoch: 0,
					sessionId: first.sessionId,
					opRef: first.opRef,
					triggerMessageId: "cap",
				}),
			),
		).toBeUndefined();
		expect(database!.inbox.turnRow(first.opRef)).toEqual(before);
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	});

test("atomic reset rolls completion and markers back when epoch advancement fails", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("rollback", "original");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	const proof = seedPersonaPrompt(first);
	const input = {
		originKey: KEY,
		epoch: 0,
		sessionId: first.sessionId,
		opRef: first.opRef,
		triggerMessageId: "rollback",
	};
	const before = database!.inbox.turnRow(first.opRef);
	const original = database!.bindings.rotateEpoch.bind(database!.bindings);
	database!.bindings.rotateEpoch = () => {
		throw new Error("injected transaction failure");
	};
	expect(() => database!.transaction((tx) => resetFailedTurn(database!, tx, input))).toThrow(
		"injected transaction failure",
	);
	expect(database!.inbox.turnRow(first.opRef)).toEqual(before);
	expect(proof()).toMatchObject({ state: "complete", resultJson: JSON.stringify(BROKER_PROMPT_BUSY_REFUSAL) });
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	database!.bindings.rotateEpoch = original;
	expect(database!.transaction((tx) => resetFailedTurn(database!, tx, input))).toBe(1);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(proof()).toBeUndefined();
	expect(database!.transaction((tx) => resetFailedTurn(database!, tx, input))).toBeUndefined();
});

test("bounded shutdown reconciliation leaves a nonterminal accepted turn durable", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("m-1", "still running");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "accepted turn did not start before shutdown");
	await manager?.drain(0);
	expect(manager?.state(KEY)).toBe("turn-running");
	expect(database?.inbox.turnRow(latestOpRef)).toMatchObject({ state: "pending", turn_state: "accepted" });
});

test("stop drains an admitted generation callback and fences queued and delayed tail callbacks", async () => {
	const port = new ScriptedSessionPort();
	let tailInput: TailAttachInput | undefined;
	const attach = port.attachTail.bind(port);
	port.attachTail = async (input) => {
		tailInput = input;
		return attach(input);
	};
	const terminal: string[] = [];
	const logs: string[] = [];
	await harness(port, { terminal: (text) => terminal.push(text) }, (line) => logs.push(line));
	enqueue("stop-generation", "keep accepted work durable");
	await manager!.notifyInbound(KEY);
	await manager!.drain(0);
	expect(logs.some((line) => line.startsWith("shutdown_hold "))).toBe(true);
	const before = database!.inbox.turnRow(latestOpRef);
	let release!: () => void;
	const blocked = new Promise<void>((resolve) => {
		release = resolve;
	});
	let entered!: () => void;
	const started = new Promise<void>((resolve) => {
		entered = resolve;
	});
	let statusCalls = 0;
	const status = port.status.bind(port);
	port.status = async (input) => {
		statusCalls++;
		entered();
		await blocked;
		return status(input);
	};
	const generation = manager!.onBrokerGeneration(1);
	await started;
	const queuedGeneration = manager!.onBrokerGeneration(2);
	const queuedTail = tailInput!.onStall?.({
		sessionId: port.sends[0]!.sessionId,
		brokerGeneration: 0,
		elapsedMs: 100_000,
	});
	let stopped = false;
	const stopping = manager!.stop().then(() => {
		stopped = true;
	});
	await Promise.resolve();
	expect(stopped).toBe(false);
	release();
	await Promise.all([generation, queuedGeneration, queuedTail, stopping]);
	expect(statusCalls).toBe(1);
	expect(database!.inbox.turnRow(latestOpRef)).toEqual(before);
	database!.close();
	database = undefined;
	const callbacks = tailInput!;
	await manager!.onBrokerGeneration(3);
	await manager!.tick(KEY);
	await manager!.reconcile(KEY);
	await callbacks.onStall?.({ sessionId: port.sends[0]!.sessionId, brokerGeneration: 0, elapsedMs: 100_000 });
	// A saved callback can outlive the tail handle and database.
	await callbacks.onFrame?.({
		kind: "message_end",
		rawKind: "message_end",
		payload: { role: "assistant", opRef: latestOpRef },
		assistantText: "late answer",
		steerEcho: false,
		idle: false,
	});
	await callbacks.onRelayLost?.({ sessionId: port.sends[0]!.sessionId, brokerGeneration: 0 });
	expect(statusCalls).toBe(1);
	expect(port.sends).toHaveLength(1);
	expect(port.steers).toHaveLength(0);
	expect(terminal).toEqual([]);
});

test("/new retires an accepted turn, fences its late output, and preserves turn recovery until terminal", async () => {
	const port = new ScriptedSessionPort();
	let retired = 0;
	const terminal: string[] = [];
	await harness(port, { retired: () => retired++, terminal: (text) => terminal.push(text) });
	enqueue("m-1", "old turn");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "accepted turn did not start before reset");
	const first = port.sends[0]!;
	await manager?.reset(KEY, JSON.stringify(ORIGIN));

	expect(retired).toBe(1);
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
	expect(database?.inbox.turnRow(latestOpRef)).toMatchObject({ state: "pending", turn_state: "accepted" });
	port.complete(first.opRef, "stale output");
	await manager!.tick(KEY);
	await eventually(() => database?.inbox.turnRow(latestOpRef)?.turn_state === "done", "retired turn did not reconcile");
	expect(terminal).toEqual([]);
});

/** The gjc 0.17.x envelope for a session the broker stopped serving, as the CLI parser surfaces it. */
function endpointStale(): GjcCliError {
	return new GjcCliError('gjc sdk session status reported failure: {"code":"endpoint_stale"}', 0, "", {
		code: "endpoint_stale",
		category: "unavailable",
		message: "The SDK endpoint is stale or unavailable.",
	});
}

/** A broker restart dropped its registry entry, without proving native producer exit. */
class DroppedSessionPort extends ScriptedSessionPort {
	readonly dropped = new Set<string>();
	override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
		if (this.dropped.has(input.sessionId)) throw endpointStale();
		return await super.status(input);
	}
	override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
		if (this.dropped.has(input.sessionId)) return { live: false, disowned: false };
		return await super.liveness(input);
	}
}

test("a /new-retired turn survives broker registry loss until its original native terminal", async () => {
	const port = new DroppedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));
	enqueue("m-1", "old turn");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "turn did not start");
	const old = port.sends[0]!;
	await manager?.reset(KEY, JSON.stringify(ORIGIN));
	expect(database?.inbox.turnRow(old.opRef)).toMatchObject({ state: "pending", turn_state: "accepted" });
	const closesBeforeLoss = port.closes.length;

	port.dropped.add(old.sessionId);
	await manager!.tick(KEY);
	expect(database?.inbox.turnRow(old.opRef)).toMatchObject({
		state: "pending",
		turn_state: "accepted",
		turn_op_ref: old.opRef,
		bound_session_id: old.sessionId,
		turn_epoch: 0,
		terminal_delivery_id: null,
	});
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
	expect(port.closes).toHaveLength(closesBeforeLoss);
	expect(logs.some((line) => line.startsWith("retired_turn_closed") && line.includes(old.opRef))).toBe(false);
	expect(port.sends).toHaveLength(1);
	port.dropped.delete(old.sessionId);
	expect(
		(await port.status({ sessionId: old.sessionId, repo: join(home, "workspace"), opRef: old.opRef })).status.status,
	).toBe("in_flight");
	port.complete(old.opRef, "original retired result");
	await manager!.tick(KEY);
	await eventually(
		() => database?.inbox.turnRow(old.opRef)?.turn_state === "done",
		"retired native terminal did not settle",
	);
	expect(database?.inbox.turnRow(old.opRef)?.terminal_delivery_id).toBe(JSON.stringify({ none: "retired" }));
	expect(port.sends).toHaveLength(1);
});

for (const restart of [false, true])
	for (const status of ["unknown", "unavailable"] as const)
		for (const registry of ["nonlive", "disowned"] as const)
			test(`accepted registry loss retains native operation (restart=${restart}, status=${status}, registry=${registry})`, async () => {
				class RegistryLossPort extends ScriptedSessionPort {
					lost = false;
					terminations = 0;
					override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
						if (this.lost && status === "unavailable") throw endpointStale();
						const report = await super.status(input);
						return this.lost ? { ...report, status: { status: "unknown" as const }, summaryCompleted: false } : report;
					}
					override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
						if (this.lost)
							return { live: registry === "nonlive" ? false : undefined, disowned: registry === "disowned" };
						return await super.liveness(input);
					}
					override async terminateHost(input: Parameters<ScriptedSessionPort["terminateHost"]>[0]) {
						this.terminations++;
						return await super.terminateHost(input);
					}
					async nativeStatus(input: Parameters<ScriptedSessionPort["status"]>[0]) {
						return await super.status(input);
					}
				}
				const port = new RegistryLossPort({ onBind: (input) => `session-e${input.epoch}` });
				const terminal: string[] = [];
				const failures: string[] = [];
				await harness(port, { terminal: (text) => terminal.push(text), failure: (text) => failures.push(text) });
				enqueue("registry-original", "execute exactly once");
				await manager!.notifyInbound(KEY);
				await eventually(() => port.sends.length === 1, "accepted turn did not start");
				const first = port.sends[0]!;
				expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
				port.lost = true;
				if (restart) {
					await manager!.stop();
					database!.close();
					database = await Store.open(join(home, "gateway.db"));
					registerFixtureBindings(port);
					manager = new PersonaSessionManager({
						database,
						port,
						instanceId: "instance-test",
						repo: join(home, "workspace"),
						onTurnStart: ({ trigger }) => ({
							text: trigger.body,
							onTerminal: ({ text }) => {
								terminal.push(text);
							},
							onFailure: ({ error }) => {
								failures.push(error.message);
							},
						}),
					});
				}
				enqueue("registry-queued", "do not dispatch while original runs", "lane_report");
				await manager!.notifyInbound(KEY);
				for (let sweep = 0; sweep < 3; sweep++) {
					await manager!.recover();
					await manager!.tick(KEY);
				}
				expect(
					(await port.nativeStatus({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef }))
						.status.status,
				).toBe("in_flight");
				expect(database!.inbox.turnRow(first.opRef)).toMatchObject({
					state: "pending",
					turn_state: "accepted",
					turn_op_ref: first.opRef,
					bound_session_id: first.sessionId,
					turn_epoch: 0,
					terminal_delivery_id: null,
				});
				expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: first.sessionId });
				expect(port.sends).toHaveLength(1);
				expect(port.binds).toHaveLength(1);
				expect(port.resumes).toHaveLength(0);
				expect(port.terminations).toBe(0);
				expect(port.closes).toHaveLength(0);
				expect(terminal).toEqual([]);
				expect(failures).toEqual([]);
				port.lost = false;
				port.complete(first.opRef, "exact original native output");
				await manager!.recover();
				await manager!.tick(KEY);
				await eventually(
					() => database!.inbox.turnRow(first.opRef)?.turn_state === "done",
					"same native terminal did not settle",
				);
				await manager!.recover();
				await manager!.tick(KEY);
				expect(terminal).toEqual(["exact original native output"]);
				expect(failures).toEqual([]);
				expect(port.sends.filter((send) => send.opRef === first.opRef)).toHaveLength(1);
				expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
			});

test("an ACCEPTED turn whose status is endpoint_stale but whose liveness is unanswerable is held, never closed or re-sent", async () => {
	class UnknownLivenessPort extends DroppedSessionPort {
		override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
			if (this.dropped.has(input.sessionId)) return { live: undefined, disowned: false };
			return await super.liveness(input);
		}
	}
	const port = new UnknownLivenessPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));
	enqueue("m-1", "question");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "turn did not start");
	const first = port.sends[0]!;
	port.dropped.add(first.sessionId);
	await manager!.tick(KEY);
	await eventually(
		() => logs.some((line) => line.startsWith("recovery_hold") && line.includes(first.opRef)),
		"unanswerable liveness did not hold the turn",
	);
	expect(database?.inbox.turnRow(first.opRef)).toMatchObject({ state: "pending", turn_state: "accepted" });
	expect(port.sends).toHaveLength(1);
	expect(logs.some((line) => line.startsWith("accepted_turn_closed"))).toBe(false);
});

test("broker registry loss never fabricates a cutoff notice even when its persistence would fail", async () => {
	const port = new DroppedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	let failNotice = true;
	const notices: string[] = [];
	await harness(
		port,
		{
			failure: (message) => {
				if (failNotice) throw new Error("ledger write failed");
				notices.push(message);
			},
		},
		(line) => logs.push(line),
	);
	enqueue("m-1", "question");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "turn did not start");
	const first = port.sends[0]!;
	port.dropped.add(first.sessionId);

	await manager!.tick(KEY).catch(() => {});
	// Registry loss cannot even attempt a cutoff notice or complete the trigger.
	expect(database?.inbox.turnRow(first.opRef)).toMatchObject({ state: "pending", turn_state: "accepted" });
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(logs.some((line) => line.startsWith("accepted_turn_closed"))).toBe(false);

	failNotice = false;
	await manager!.tick(KEY);
	expect(database?.inbox.turnRow(first.opRef)).toMatchObject({ state: "pending", turn_state: "accepted" });
	expect(notices).toHaveLength(0);
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	port.dropped.delete(first.sessionId);
	port.complete(first.opRef, "original native result");
	await manager!.tick(KEY);
	await eventually(
		() => database?.inbox.turnRow(first.opRef)?.turn_state === "done",
		"original native terminal did not settle",
	);
	await manager!.tick(KEY);
	expect(notices).toHaveLength(0);
	expect(port.sends).toHaveLength(1);
});

/**
 * The 2026-09-29 wedge: an ACCEPTED turn whose operation never settles on a
 * session the broker reports live and idle. `stale` answers status
 * endpoint_stale (case A: host force-ended mid-tool); `pending` reports
 * terminal_ok whose original output is never provable (case B: receipt missing).
 */
class WedgedSessionPort extends ScriptedSessionPort {
	readonly stale = new Set<string>();
	readonly pending = new Set<string>();
	livenessFails = false;
	override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
		if (this.stale.has(input.sessionId)) throw endpointStale();
		return await super.status(input);
	}
	override async fetchWorkerOutput(input: Parameters<ScriptedSessionPort["fetchWorkerOutput"]>[0]) {
		if (this.pending.has(input.opRef)) return { status: "absent", code: "output_pending" } as const;
		return await super.fetchWorkerOutput(input);
	}
	override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
		if (this.livenessFails) throw new Error("inspect timed out");
		return await super.liveness(input);
	}
}

async function wedgedHarness(
	port: WedgedSessionPort,
	source: "platform" | "lane_report" = "platform",
	body = "question",
) {
	const clock = { offsetMs: 0 };
	const logs: string[] = [];
	const terminal: string[] = [];
	const recorded: string[] = [];
	const failures: string[] = [];
	const holds: string[] = [];
	await harness(
		port,
		{
			terminal: (text, alreadyPosted) => (alreadyPosted ? recorded : terminal).push(text),
			failure: (message) => failures.push(message),
		},
		(line) => logs.push(line),
		{
			now: () => Date.now() + clock.offsetMs,
			onBindHold: ({ reason, trigger }) => {
				holds.push(`${reason}:${trigger.message_id}`);
			},
		},
	);
	enqueue("m-1", body, source);
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "turn did not start");
	const first = port.sends[0]!;
	expect(database?.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
	return { clock, logs, terminal, recorded, failures, holds, first };
}

const MINUTE = 60_000;
const OLD_IDLE_REGISTRY_AGE_MS = 10 * MINUTE;

/** The durable late-result watch of a settled turn, if any. */
function lateWatch(opRef: string) {
	const raw = database!.core.metaGet(`terminal-text-late:${KEY}#${opRef}`);
	return raw === undefined
		? undefined
		: (JSON.parse(raw) as { since: number; probes: number; nextProbeAt: number; noticed: boolean });
}

for (const lostAck of [false, true])
	test(`a stall retains unknown operation tracking (lostAck=${lostAck})`, async () => {
		class UnknownObservationPort extends ScriptedSessionPort {
			unknown = true;
			override async send(input: Parameters<ScriptedSessionPort["send"]>[0]) {
				const receipt = await super.send(input);
				if (lostAck) throw new Error("ACK lost after native admission");
				return receipt;
			}
			override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
				const report = await super.status(input);
				return this.unknown ? { ...report, status: { status: "unknown" as const } } : report;
			}
		}
		const port = new UnknownObservationPort();
		const terminal: string[] = [];
		await harness(port, { terminal: (text) => terminal.push(text) });
		enqueue("stalled-original", "execute once");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		await manager!.tick(KEY);
		port.emitStall(first.sessionId);
		await manager!.reconcile(KEY);
		expect(manager!.state(KEY)).toBe("turn-running");
		expect(port.tailsOf(first.sessionId)).toHaveLength(1);
		expect(port.closes).toHaveLength(0);
		expect(database!.inbox.turnRow(first.opRef)).toMatchObject({
			state: "pending",
			turn_state: lostAck ? "bound" : "accepted",
			bound_session_id: first.sessionId,
			turn_epoch: 0,
		});
		port.unknown = false;
		port.complete(first.opRef, "original result after observation recovered");
		await manager!.tick(KEY);
		await eventually(
			() => database!.inbox.turnRow(first.opRef)?.turn_state === "done",
			"stall orphaned original operation",
		);
		expect(terminal).toEqual(["original result after observation recovered"]);
		expect(port.sends).toHaveLength(1);
	});

test("an unknown observation followed by native terminal before the first stall delivers the original answer", async () => {
	class UnknownObservationPort extends ScriptedSessionPort {
		unknown = true;
		override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
			const report = await super.status(input);
			return this.unknown ? { ...report, status: { status: "unknown" as const } } : report;
		}
	}
	const port = new UnknownObservationPort();
	const terminal: string[] = [];
	await harness(port, { terminal: (text) => terminal.push(text) });
	enqueue("terminal-before-stall", "execute once");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	await manager!.reconcile(KEY);
	port.unknown = false;
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "original answer without a terminal frame");
	port.emitStall(first.sessionId);
	await manager!.reconcile(KEY);
	await eventually(
		() => database!.inbox.turnRow(first.opRef)?.turn_state === "done",
		"original terminal remained held",
	);
	expect(terminal).toEqual(["original answer without a terminal frame"]);
	expect(database!.inbox.turnRow(first.opRef)?.terminal_delivery_id).not.toBe(JSON.stringify({ none: "retired" }));
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: first.sessionId });
	expect(port.sends).toHaveLength(1);
});

for (const outcome of ["refused", "terminating", "error", "resumed_activity"] as const)
	test(`old idle registry does not close accepted work (${outcome})`, async () => {
		const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
		const { clock, terminal, failures, first } = await wedgedHarness(port);
		port.appendAssistant(first.sessionId, "intermediate transcript, not a receipt");
		port.setActivity(first.sessionId, "idle");
		let terminationAttempts = 0;
		port.terminateHost = async () => {
			terminationAttempts++;
			if (outcome === "error") throw new Error("termination transport failed");
			if (outcome === "terminating") return { outcome: "terminating", pid: 123 };
			return { outcome: "refused", reason: "process_identity_changed" };
		};
		if (outcome === "resumed_activity") {
			const read = port.fetchAssistantSince.bind(port);
			port.fetchAssistantSince = async (input) => {
				const answer = await read(input);
				await Promise.resolve();
				port.emitAssistant(first.sessionId, "native work resumed", "resumed", first.opRef);
				port.setActivity(first.sessionId, "tool", Date.now());
				return answer;
			};
		}
		clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
		await manager!.tick(KEY);
		expect(database!.inbox.turnRow(first.opRef)).toMatchObject({
			state: "pending",
			turn_state: "accepted",
			turn_op_ref: first.opRef,
			bound_session_id: first.sessionId,
			turn_epoch: 0,
		});
		expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: first.sessionId });
		expect(terminal).toEqual([]);
		expect(failures).toEqual([]);
		expect(terminationAttempts).toBe(0);
		expect(port.sends).toHaveLength(1);
	});

test("case A: stale status and old idle registry retain accepted identity until native completion", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, failures, first } = await wedgedHarness(port);
	port.stale.add(first.sessionId);
	port.appendAssistant(first.sessionId, "the answer to a steer");
	port.setActivity(first.sessionId, "idle");

	// Before the bound: the ordinary hold, nothing released or killed.
	for (const offset of [0, 5 * MINUTE, OLD_IDLE_REGISTRY_AGE_MS - MINUTE]) {
		clock.offsetMs = offset;
		await manager!.tick(KEY);
	}
	expect(logs.some((line) => line.includes("reason=status_unavailable") && line.includes(first.opRef))).toBe(true);
	expect(logs.some((line) => line.startsWith("wedged_turn_released"))).toBe(false);
	expect(database?.inbox.turnRow(first.opRef)).toMatchObject({ state: "pending", turn_state: "accepted" });
	expect(port.closes).toHaveLength(0);
	expect(terminal).toEqual([]);

	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)).toMatchObject({
		state: "pending",
		turn_state: "accepted",
		turn_op_ref: first.opRef,
		bound_session_id: first.sessionId,
		turn_epoch: 0,
	});
	expect(terminal).toEqual([]);
	expect(failures).toEqual([]);
	expect(port.closes).toHaveLength(0);
	expect(port.sends).toHaveLength(1);
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	port.stale.delete(first.sessionId);
	port.complete(first.opRef, "native final answer");
	await manager!.tick(KEY);
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "native terminal did not settle");
	expect(terminal).toEqual(["native final answer"]);
	enqueue("m-2", "next question");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 2, "next message was not dispatched");
	expect(port.sends[1]!.text).toBe("next question");
	expect(port.sends[1]!.sessionId).toBe(first.sessionId);
});

test("case A with an empty transcript and old idle registry remains held without a cut-off notice", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, failures, first } = await wedgedHarness(port);
	port.stale.add(first.sessionId);
	port.setActivity(first.sessionId, "idle");
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)).toMatchObject({
		state: "pending",
		turn_state: "accepted",
		turn_op_ref: first.opRef,
		bound_session_id: first.sessionId,
	});
	expect(logs.some((line) => line.startsWith("accepted_turn_closed"))).toBe(false);
	expect(terminal).toEqual([]);
	expect(failures).toEqual([]);
	expect(port.closes).toHaveLength(0);
	expect(port.sends).toHaveLength(1);
});

test("in_flight status is not overridden by old idle registry or transcript text", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, first } = await wedgedHarness(port);
	port.appendAssistant(first.sessionId, "answered");
	port.setActivity(first.sessionId, "idle");
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)).toMatchObject({
		state: "pending",
		turn_state: "accepted",
		turn_op_ref: first.opRef,
		bound_session_id: first.sessionId,
	});
	expect(logs.some((line) => line.startsWith("accepted_turn_closed"))).toBe(false);
	expect(terminal).toEqual([]);
	expect(port.closes).toHaveLength(0);
	expect(port.sends).toHaveLength(1);
});

async function caseB(port: WedgedSessionPort, source: "platform" | "lane_report" = "platform", body?: string) {
	const fixture = await wedgedHarness(port, source, body);
	const { first, logs } = fixture;
	port.pending.add(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "");
	port.setActivity(first.sessionId, "idle");
	await manager!.tick(KEY);
	await eventually(
		() => logs.some((line) => line.includes("reason=no_assistant_text_for_terminal") && line.includes(first.opRef)),
		`terminal_ok with pending output was not held:\n${logs.join("\n")}`,
	);
	return fixture;
}

test("terminal recovery follows the bound Korean request even with a newer English message", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, terminal, first } = await caseB(port, "platform", "이 작업을 도와주세요");
	enqueue("m-2", "Please help with another task");
	port.pending.delete(first.opRef);
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager?.tick(KEY);
	expect(terminal).toHaveLength(1);
	expect(terminal[0]).toContain("[턴 완료됨]");
});

test("terminal recovery ignores lane report language and uses the live locale without human history", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, terminal, first } = await caseB(port, "lane_report");
	manager?.setDefaultLocale("ko");
	port.pending.delete(first.opRef);
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager?.tick(KEY);
	expect(terminal).toHaveLength(1);
	expect(terminal[0]).toContain("[턴 완료됨]");
});

test("case B: terminal_ok with pending output uses a late exact output inside the recovery window", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, failures, first } = await caseB(port);
	port.appendAssistant(first.sessionId, "the real answer");

	clock.offsetMs = 30_000;
	await manager!.tick(KEY);
	expect(logs.some((line) => line.startsWith("wedged_turn_released"))).toBe(false);
	expect(database!.inbox.turnRow(first.opRef)).toMatchObject({
		state: "pending",
		turn_state: "accepted",
		turn_op_ref: first.opRef,
		bound_session_id: first.sessionId,
	});
	expect(terminal).toEqual([]);
	expect(failures).toEqual([]);
	// A healthy host is not killed and the binding is kept while the receipt may still arrive.
	expect(port.closes).toHaveLength(0);
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(logs.some((line) => line.startsWith("accepted_turn_closed"))).toBe(false);
	port.pending.delete(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "exact original result");
	await manager!.tick(KEY);
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "exact output did not settle");
	expect(terminal).toEqual(["exact original result"]);
	expect(port.sends).toHaveLength(1);
});

test("case B with only [SILENT] in the transcript never substitutes it for the missing receipt", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, failures, holds, first } = await caseB(port);
	port.appendAssistant(first.sessionId, "[SILENT]");
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	// Settled without an answer: the transcript's [SILENT] is not taken for one.
	expect(terminal).toEqual([]);
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`]);
	expect(failures).toEqual([]);
	expect(logs.some((line) => line.startsWith("accepted_turn_closed"))).toBe(false);
	expect(port.closes).toHaveLength(0);
});

test("an unrelated confirmed delivery cannot settle a terminal operation with pending output", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, recorded, failures, holds, first } = await caseB(port);
	port.appendAssistant(first.sessionId, "already posted");
	database!.transaction((tx) => {
		database!.outbox.create(tx, {
			deliveryId: "delivery-earlier",
			turnId: "turn-earlier",
			originKey: KEY,
			payloadJson: JSON.stringify({ origin: ORIGIN, role: "assistant", text: "already posted", final: true }),
		});
		database!.outbox.confirm(tx, "delivery-earlier");
	});
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(terminal).toEqual([]);
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`]);
	expect(recorded).toEqual([]);
	expect(failures).toEqual([]);
	expect(logs.some((line) => line.startsWith("accepted_turn_closed"))).toBe(false);
});

test("case B with no transcript settles with a pending notice after the recovery window and keeps the answer slot free", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, failures, holds, first } = await caseB(port);
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(terminal).toEqual([]);
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`]);
	// No terminal part is claimed: the late answer still owns the trigger's slot.
	expect(terminalDeliveryIds(database!.inbox.turnRow(first.opRef)?.terminal_delivery_id ?? null)).toEqual([]);
	expect(lateWatch(first.opRef)).toMatchObject({ probes: 0, noticed: true });
	expect(logs.some((line) => line.startsWith("terminal_text_late_watch") && line.includes(first.opRef))).toBe(true);
	expect(failures).toEqual([]);
	expect(logs.some((line) => line.startsWith("accepted_turn_closed"))).toBe(false);
	expect(port.closes).toHaveLength(0);
	expect(port.sends).toHaveLength(1);
});

test("an internal report turn that ends on an awaited tool result settles silently without probing (#993)", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { logs, terminal, failures, first } = await wedgedHarness(port, "lane_report");
	port.emitTool(first.sessionId, { toolName: "task", args: { tasks: [{ id: "Review", await: true }] } });
	port.emitToolEnd(first.sessionId, "task");
	port.pending.add(first.opRef);
	port.completeWithoutAnswerFrame(first.opRef, "", { receiptState: "missing" });
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "yielded turn did not settle");
	expect(terminal).toEqual(["[SILENT]"]);
	expect(failures).toEqual([]);
	expect(logs.some((line) => line.startsWith("terminal_text_yielded") && line.includes(first.opRef))).toBe(true);
	expect(logs.some((line) => line.includes("no_assistant_text_for_terminal"))).toBe(false);
	expect(logs.some((line) => line.startsWith("terminal_text_unrecoverable"))).toBe(false);
	expect(port.workerOutputReads.filter((read) => read.opRef === first.opRef).length).toBeLessThanOrEqual(1);
	expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBe(JSON.stringify([first.sessionId, 0, first.opRef]));
	expect(port.sends).toHaveLength(1);
});

for (const priorDebt of [false, true])
	test(`a gateway that stops between a tool-boundary end and settlement still recovers the yield (priorDebt=${priorDebt}) (#993)`, async () => {
		class UnobservedStatusPort extends WedgedSessionPort {
			unknown = true;
			override async status(input: Parameters<WedgedSessionPort["status"]>[0]) {
				const report = await super.status(input);
				return this.unknown ? { ...report, status: { status: "unknown" as const } } : report;
			}
		}
		const port = new UnobservedStatusPort({ onBind: (input) => `session-e${input.epoch}` });
		const { logs, terminal, failures, first } = await wedgedHarness(port);
		// An earlier settled yield of this session may still owe its report.
		const prior = JSON.stringify([first.sessionId, 0, "gw-p-earlier-yield"]);
		if (priorDebt) database!.core.metaSet(`agent_run_owed:${KEY}`, prior);
		port.emitTool(first.sessionId, { toolName: "task", args: { tasks: [{ id: "Review", await: true }] } });
		port.emitToolEnd(first.sessionId, "task");
		port.pending.add(first.opRef);
		// The run yields, but its status is not readable before this gateway stops.
		port.completeWithoutAnswerFrame(first.opRef, "", { receiptState: "missing" });
		await eventually(
			() => database!.core.metaGet(`tool_boundary_end:${first.opRef}`) !== undefined,
			"the tool-boundary end was not recorded",
		);
		expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
		expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBe(priorDebt ? prior : undefined);
		await manager!.stop();
		port.unknown = false;
		manager = new PersonaSessionManager({
			database: database!,
			port,
			instanceId: "instance-test",
			repo: join(home, "workspace"),
			log: (line) => logs.push(line),
			onTurnStart: ({ trigger }) => ({
				text: trigger.body,
				onTerminal: ({ text }) => {
					terminal.push(text);
				},
				onFailure: ({ error }) => {
					failures.push(error.message);
				},
			}),
		});
		await manager.recover();
		await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "the yield was held");
		expect(terminal).toEqual(["[SILENT]"]);
		expect(failures).toEqual([]);
		expect(
			logs.some((line) => line.includes("reason=operation_uncertain") || line.includes("terminal_missing_receipt")),
		).toBe(false);
		expect(logs.some((line) => line.startsWith("terminal_text_yielded") && line.includes("reason=recorded"))).toBe(
			true,
		);
		// The latest yield owes the report, which covers the earlier one too; the evidence is spent.
		expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBe(JSON.stringify([first.sessionId, 0, first.opRef]));
		expect(database!.core.metaGet(`tool_boundary_end:${first.opRef}`)).toBeUndefined();
	});

test("a recorded yield is re-derived after its relay evidence was lost, without resend advice (#993)", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { logs, terminal, failures, first } = await wedgedHarness(port);
	// A previous gateway classified the yield and stopped before settling the trigger.
	database!.core.metaSet(`agent_run_owed:${KEY}`, JSON.stringify([first.sessionId, 0, first.opRef]));
	port.pending.add(first.opRef);
	port.completeWithoutAnswerFrame(first.opRef, "", { receiptState: "missing" });
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "recorded yield did not settle");
	expect(terminal).toEqual(["[SILENT]"]);
	expect(failures).toEqual([]);
	expect(logs.some((line) => line.startsWith("terminal_text_yielded") && line.includes("reason=recorded"))).toBe(true);
	expect(logs.some((line) => line.startsWith("terminal_text_unrecoverable"))).toBe(false);
});

for (const continuation of [
	"none",
	"late_start",
	"unseen_start",
	"jobs_then_unseen_start",
	"observed_end_then_gap",
] as const)
	test(`a gateway restart between yield classification and settlement settles the recorded yield (continuation=${continuation}) (#993)`, async () => {
		const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
		const { logs, terminal, failures, first } = await wedgedHarness(port);
		await manager!.stop();
		// The previous gateway classified the yield and stopped before completing the trigger.
		database!.core.metaSet(`agent_run_owed:${KEY}`, JSON.stringify([first.sessionId, 0, first.opRef]));
		port.pending.add(first.opRef);
		port.completeWithoutAnswerFrame(first.opRef, "", { receiptState: "missing" });
		const noticeTimers: Array<() => void> = [];
		manager = new PersonaSessionManager({
			database: database!,
			port,
			instanceId: "instance-test",
			repo: join(home, "workspace"),
			log: (line) => logs.push(line),
			setTimeout: (work, delay) => {
				if (delay === 3_000) {
					noticeTimers.push(work);
					return work;
				}
				return setTimeout(work, delay);
			},
			clearTimeout: (timer) => {
				if (typeof timer !== "function") clearTimeout(timer as ReturnType<typeof setTimeout>);
			},
			onTurnStart: ({ trigger }) => ({
				text: trigger.body,
				onTerminal: ({ text }) => {
					terminal.push(text);
				},
				onFailure: ({ error }) => {
					failures.push(error.message);
				},
			}),
		});
		await manager.recover();
		await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "recorded yield was held");
		expect(terminal).toEqual(["[SILENT]"]);
		expect(failures).toEqual([]);
		expect(
			logs.some((line) => line.includes("reason=operation_uncertain") || line.includes("terminal_missing_receipt")),
		).toBe(false);
		expect(logs.some((line) => line.startsWith("terminal_text_yielded") && line.includes("reason=recorded"))).toBe(
			true,
		);
		// Nothing watched the session: once a sweep sees it affirmatively idle with no
		// jobs, even after reattaching on an inconclusive sweep, the continuation is reported.
		const enqueued = () => logs.some((line) => line.startsWith("agent_run_notice_enqueued "));
		database!.transaction((tx) => database!.bindings.touch(tx, KEY, JSON.stringify(ORIGIN)));
		await manager.sweepIdleHosts();
		expect(noticeTimers).toHaveLength(0);
		port.setActivity(first.sessionId, "idle");
		await manager.sweepIdleHosts();
		expect(noticeTimers).toHaveLength(1);
		expect(enqueued()).toBe(false);
		if (continuation === "unseen_start") {
			// The continuation starts in the reattachment gap: no agent_start arrives,
			// but the host is working when the provisional end would be reported.
			port.setActivity(first.sessionId, "working");
			for (const work of noticeTimers.splice(0)) work();
			await eventually(
				() => logs.some((line) => line.includes("reason=end_unconfirmed")),
				"the provisional end was not rechecked",
			);
			expect(enqueued()).toBe(false);
			expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeDefined();
			// A sweep sees it working, then idle; a chained continuation starts
			// unseen again before the notice comes due.
			await manager.sweepIdleHosts();
			port.setActivity(first.sessionId, "idle");
			await manager.sweepIdleHosts();
			expect(noticeTimers).toHaveLength(1);
			port.setActivity(first.sessionId, "working");
			for (const work of noticeTimers.splice(0)) work();
			await eventually(
				() => logs.filter((line) => line.includes("reason=end_unconfirmed")).length === 2,
				"the working-to-idle end was not rechecked",
			);
			expect(enqueued()).toBe(false);
			expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeDefined();
			port.setActivity(first.sessionId, "idle");
			await manager.sweepIdleHosts();
			expect(noticeTimers).toHaveLength(1);
		}
		if (continuation === "jobs_then_unseen_start") {
			// The provisional end comes due while a job still runs. The relay then
			// drops, a sweep sees work and then idle again (a fresh gap inference),
			// and the last job's continuation starts unseen before that notice is due.
			const job = [{ id: "late-review", type: "task", label: "review" }] as const;
			port.hostJobs.set(first.sessionId, job);
			for (const work of noticeTimers.splice(0)) work();
			await eventually(
				() => logs.some((line) => line.includes("agent_run_notice_deferred") && line.includes("jobs=1")),
				"the provisional end did not wait for the job",
			);
			await port.tailsOf(first.sessionId).at(-1)!.close();
			port.setActivity(first.sessionId, "working");
			await manager.sweepIdleHosts();
			port.setActivity(first.sessionId, "idle");
			await manager.sweepIdleHosts();
			expect(noticeTimers).toHaveLength(1);
			port.hostJobs.set(first.sessionId, []);
			port.setActivity(first.sessionId, "working");
			for (const work of noticeTimers.splice(0)) work();
			await eventually(
				() => logs.some((line) => line.includes("reason=end_unconfirmed")),
				"the re-inferred end was not rechecked",
			);
			expect(enqueued()).toBe(false);
			expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeDefined();
			port.setActivity(first.sessionId, "idle");
			await manager.sweepIdleHosts();
			expect(noticeTimers).toHaveLength(1);
		}
		if (continuation === "late_start" || continuation === "observed_end_then_gap") {
			// The inferred end is only provisional: the continuation starts within the
			// notice delay and its own lifecycle carries the single report.
			const tail = port.tailsOf(first.sessionId).at(-1)!;
			tail.emit({ kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false });
			await Bun.sleep(10);
			for (const work of noticeTimers.splice(0)) work();
			await Bun.sleep(10);
			expect(enqueued()).toBe(false);
			tail.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
			await eventually(() => noticeTimers.length === 1, "the real end did not arm the notice");
			if (continuation === "observed_end_then_gap") {
				// The observed end launched more awaited work; the relay drops and the
				// next continuation starts unseen before the notice comes due.
				await port.tailsOf(first.sessionId).at(-1)!.close();
				port.setActivity(first.sessionId, "working");
				for (const work of noticeTimers.splice(0)) work();
				await eventually(
					() => logs.some((line) => line.includes("reason=end_unconfirmed")),
					"the observed end was not rechecked after the relay dropped",
				);
				expect(enqueued()).toBe(false);
				expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeDefined();
				port.setActivity(first.sessionId, "idle");
				await manager.sweepIdleHosts();
				expect(noticeTimers).toHaveLength(1);
			}
		}
		for (const work of noticeTimers.splice(0)) work();
		await eventually(enqueued, "the owed continuation was not reported");
		expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(1);
		expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeUndefined();
	});

test("a recorded yield whose answer arrives after all delivers it and clears the debt (#993)", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { terminal, failures, first } = await wedgedHarness(port);
	database!.core.metaSet(`agent_run_owed:${KEY}`, JSON.stringify([first.sessionId, 0, first.opRef]));
	port.completeWithoutAnswerFrame(first.opRef, "late durable answer");
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "the answer did not settle");
	expect(terminal).toEqual(["late durable answer"]);
	expect(failures).toEqual([]);
	expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeUndefined();
});

test("a yield after pre-tool progress text delivers that text and still records the owed report (#993)", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { logs, terminal, failures, first } = await wedgedHarness(port, "lane_report");
	port.emitAssistant(first.sessionId, "Launching the reviews now.", "progress", first.opRef);
	port.emitTool(first.sessionId, { toolName: "task", args: { tasks: [{ id: "Review", await: true }] } });
	port.emitToolEnd(first.sessionId, "task");
	port.completeWithoutAnswerFrame(first.opRef, "", { receiptState: "missing" });
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "yielded turn did not settle");
	expect(terminal).toEqual(["Launching the reviews now."]);
	expect(failures).toEqual([]);
	expect(logs.some((line) => line.startsWith("terminal_text_yielded") && line.includes("text=interim"))).toBe(true);
	expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBe(JSON.stringify([first.sessionId, 0, first.opRef]));
});

test("a run cancelled right after a tool result is not a yield: its lost reply is still reported (#993)", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, first } = await wedgedHarness(port, "lane_report");
	port.emitTool(first.sessionId, { toolName: "bash" });
	port.emitToolEnd(first.sessionId, "bash");
	port.pending.add(first.opRef);
	port.completeWithoutAnswerFrame(first.opRef, "", {
		outcome: { kind: "stopped", reason: "cancelled" },
		receiptState: "missing",
	});
	await eventually(
		() => logs.some((line) => line.includes("reason=no_assistant_text_for_terminal") && line.includes(first.opRef)),
		"a cancelled run was not held for recovery",
	);
	port.pending.delete(first.opRef);
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(terminal).toHaveLength(1);
	expect(terminal[0]).toContain("internal update");
	expect(logs.some((line) => line.startsWith("terminal_text_yielded"))).toBe(false);
	expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeUndefined();
});

test("a tool-boundary end whose receipt exists is not a yield: its late answer is delivered once (#993)", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { logs, terminal, failures, first } = await wedgedHarness(port, "lane_report");
	port.emitTool(first.sessionId, { toolName: "bash" });
	port.emitToolEnd(first.sessionId, "bash");
	port.pending.add(first.opRef);
	port.completeWithoutAnswerFrame(first.opRef, "");
	await eventually(
		() => logs.some((line) => line.includes("reason=no_assistant_text_for_terminal") && line.includes(first.opRef)),
		"a present receipt with pending output was not held for recovery",
	);
	expect(logs.some((line) => line.startsWith("terminal_text_yielded"))).toBe(false);
	port.pending.delete(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "late durable answer");
	await manager!.tick(KEY);
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "the late answer did not settle");
	expect(terminal).toEqual(["late durable answer"]);
	expect(failures).toEqual([]);
	expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeUndefined();
});

test("agent-owned lifecycle buffered before the turn's relay dies is still reported (#993)", async () => {
	const port = new ScriptedSessionPort();
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));
	enqueue("dead-relay-early", "start background work");
	await manager!.notifyInbound(KEY);
	const send = port.sends[0]!;
	const tail = port.tailsOf(send.sessionId)[0]!;
	tail.emit({ kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false });
	tail.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(
		() => logs.filter((line) => line.startsWith("agent_run_lifecycle_buffered ")).length === 2,
		"the early agent-owned pair was not buffered",
	);
	// The relay dies before the owned terminal frame: the turn settles by status.
	port.complete(send.opRef, "working");
	port.killRelay(send.opRef);
	await eventually(() => manager!.state(KEY) === "idle", "the turn did not settle after relay death");
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_autonomous_end ")),
		"the buffered continuation was dropped",
	);
});

test("agent-owned lifecycle buffered before a broker-generation fence is never replayed (#993)", async () => {
	const port = new ScriptedSessionPort();
	const logs: string[] = [];
	let generation = 0;
	await harness(port, {}, (line) => logs.push(line), { brokerGeneration: () => generation });
	enqueue("fenced-early", "start background work");
	await manager!.notifyInbound(KEY);
	const send = port.sends[0]!;
	const start = { kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false } as const;
	port.tailsOf(send.sessionId)[0]!.emit(start);
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_lifecycle_buffered ")),
		"the early agent-owned start was not buffered",
	);
	generation = 1;
	await manager!.onBrokerGeneration(1);
	expect(logs.some((line) => line.startsWith("broker_generation_fenced "))).toBe(true);
	port.complete(send.opRef, "working");
	await manager!.reconcile(KEY);
	await eventually(() => manager!.state(KEY) === "idle", "the fenced turn did not settle");
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_observer_open ")),
		"no observer was armed at settlement",
	);
	// The new broker's tail reports an end with no start of its own: the stale
	// buffered start must not have marked the observer active.
	const tail = port.tailsOf(send.sessionId).at(-1)!;
	tail.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_unattributed_end ")),
		"the end was not treated as unattributed",
	);
	expect(logs.some((line) => line.startsWith("agent_run_autonomous_end "))).toBe(false);
});

test("an assistant message after the last tool result is not a yield: a lost reply still gets the resend notice", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, first } = await wedgedHarness(port);
	port.emitTool(first.sessionId, { toolName: "read" });
	port.emitToolEnd(first.sessionId, "read");
	// The final assistant message carried no reportable text and its receipt never arrives.
	port.emitAssistant(first.sessionId, "", "final-empty", first.opRef);
	port.pending.add(first.opRef);
	port.completeWithoutAnswerFrame(first.opRef, "", { receiptState: "missing" });
	await eventually(
		() => logs.some((line) => line.includes("reason=no_assistant_text_for_terminal") && line.includes(first.opRef)),
		"a lost final reply was not held for recovery",
	);
	port.pending.delete(first.opRef);
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(terminal).toHaveLength(1);
	expect(terminal[0]).toContain("Send the request again");
	expect(logs.some((line) => line.startsWith("terminal_text_yielded"))).toBe(false);
	expect(logs.some((line) => line.startsWith("terminal_text_unrecoverable") && line.includes("notice=resend"))).toBe(
		true,
	);
});

test("an internal report turn whose reply is genuinely lost never asks the user to resend (#993)", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, failures, first } = await wedgedHarness(port, "lane_report");
	port.pending.add(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "");
	port.setActivity(first.sessionId, "idle");
	await manager!.tick(KEY);
	await eventually(
		() => logs.some((line) => line.includes("reason=no_assistant_text_for_terminal") && line.includes(first.opRef)),
		"terminal_ok with pending output was not held",
	);
	port.pending.delete(first.opRef);
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(terminal).toHaveLength(1);
	expect(terminal[0]).toContain("[turn completed]");
	expect(terminal[0]).toContain("internal update");
	expect(terminal[0]).not.toContain("Send the request again");
	expect(failures).toEqual([]);
	expect(logs.some((line) => line.startsWith("terminal_text_unrecoverable") && line.includes("notice=internal"))).toBe(
		true,
	);
	expect(port.sends).toHaveLength(1);
});

test("terminal text recovery is bounded by attempts and rechecks, then stops", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { terminal, holds, first } = await caseB(port);
	const reads = () => port.workerOutputReads.filter((read) => read.opRef === first.opRef).length;
	const settled = () => database!.inbox.turnRow(first.opRef)?.turn_state === "done";
	for (let attempt = 0; attempt < 12 && !settled(); attempt++) await manager!.tick(KEY);
	expect(settled()).toBe(true);
	expect(terminal).toEqual([]);
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`]);
	const settledReads = reads();
	expect(settledReads).toBeLessThanOrEqual(12);
	await manager!.tick(KEY);
	expect(reads()).toBe(settledReads);
	expect(holds).toHaveLength(1);
});

test("terminal text recovery window survives a gateway restart instead of restarting", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const clock = { offsetMs: 0 };
	const logs: string[] = [];
	const terminal: string[] = [];
	const failures: string[] = [];
	const timing = { now: () => Date.now() + clock.offsetMs };
	await harness(
		port,
		{
			terminal: (text) => terminal.push(text),
			failure: (message) => failures.push(message),
		},
		(line) => logs.push(line),
		timing,
	);
	enqueue("m-1", "question");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "turn did not start");
	const first = port.sends[0]!;
	port.pending.add(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "");
	port.setActivity(first.sessionId, "idle");
	await manager!.tick(KEY);
	await eventually(
		() => logs.some((line) => line.includes("reason=no_assistant_text_for_terminal") && line.includes(first.opRef)),
		"terminal_ok with pending output was not held",
	);
	const missKey = `terminal_text_miss:${first.opRef}`;
	const firstMissAt = database!.core.metaGet(missKey);
	expect(firstMissAt).toBeDefined();

	// Restart three quarters of the way through the window. The first miss is durable, so
	// the recovered actor continues the same window; a deadline restarted on boot would
	// still be held here and would not expire until a full window after the restart.
	clock.offsetMs = 45_000;
	await manager!.stop();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		submissionRetryDelayMs: 1,
		log: (line) => logs.push(line),
		...timing,
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onTerminal: ({ text }) => {
				terminal.push(text);
			},
			onFailure: ({ error }) => {
				failures.push(error.message);
			},
		}),
	});
	await manager.recover();
	expect(database.inbox.turnRow(first.opRef)).toMatchObject({ state: "pending", turn_state: "accepted" });
	expect(terminal).toEqual([]);

	// Recovery reads the status itself, so the baseline is taken after it: the tick below
	// must re-check on its own, and the restart and that miss leave the deadline untouched.
	const readsAfterRecover = port.statusReads.length;
	await manager.tick(KEY);
	await eventually(() => port.statusReads.length > readsAfterRecover, "recovered turn did not re-check its status");
	expect(database.core.metaGet(missKey)).toBe(firstMissAt);
	expect(database.inbox.turnRow(first.opRef)).toMatchObject({ state: "pending", turn_state: "accepted" });
	expect(terminal).toEqual([]);

	// Past the original deadline, not merely a full window after the restart.
	clock.offsetMs = MINUTE + 1_000;
	await manager.tick(KEY);
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "window did not expire");
	// Settled without an answer; the pending result moves to the late watch.
	expect(terminal).toEqual([]);
	expect(failures).toEqual([]);
	expect(database.core.metaGet(missKey)).toBeUndefined();
	expect(lateWatch(first.opRef)).toMatchObject({ since: Number(firstMissAt), probes: 0 });
});

/** A case B turn settled past the recovery window with its result still pending. */
async function settledPendingTurn(port: WedgedSessionPort) {
	const fixture = await caseB(port);
	fixture.clock.offsetMs = 2 * MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(fixture.first.opRef)?.turn_state).toBe("done");
	expect(fixture.holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`]);
	expect(fixture.terminal).toEqual([]);
	return fixture;
}

test("an ambiguous unavailable read keeps the late watch until the answer arrives", async () => {
	const port = new WedgedSessionPort();
	const { clock, terminal, first } = await settledPendingTurn(port);
	const read = port.fetchWorkerOutput.bind(port);
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable" });
	clock.offsetMs += 2 * MINUTE;
	await manager!.recover();
	expect(lateWatch(first.opRef)).toBeDefined();
	port.fetchWorkerOutput = read;
	port.pending.delete(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "late answer");
	clock.offsetMs += 5 * MINUTE;
	await manager!.recover();
	expect(terminal).toEqual(["late answer"]);
	expect(lateWatch(first.opRef)).toBeUndefined();
});

test("retention protects an aged trigger only while its late watch is active", async () => {
	const { first } = await settledPendingTurn(new WedgedSessionPort());
	const db = database!;
	const sweep = () => db.transaction((tx) => db.inbox.sweep(tx, { historyCutoff: "2099-01-01", batch: 100 }));
	sweep();
	expect(db.inbox.turnRow(first.opRef)).toBeDefined();
	db.core.metaDelete(`terminal-text-late:${KEY}#${first.opRef}`);
	sweep();
	expect(db.inbox.turnRow(first.opRef)).toBeUndefined();
});

test("a result saved after the recovery window is posted once by the late probe, on its backoff", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, holds, failures, first } = await settledPendingTurn(port);
	const reads = () => port.statusReads.filter((read) => read.opRef === first.opRef).length;
	const settledReads = reads();
	// The first late probe waits for its backoff: an immediate sweep reads nothing.
	await manager!.recover();
	expect(reads()).toBe(settledReads);

	port.pending.delete(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "late answer");
	clock.offsetMs += 2 * MINUTE;
	await manager!.recover();
	expect(terminal).toEqual(["late answer"]);
	expect(lateWatch(first.opRef)).toBeUndefined();
	expect(logs.some((line) => line.startsWith("terminal_text_late_delivered") && line.includes(first.opRef))).toBe(true);

	// Later sweeps neither read nor post again.
	const deliveredReads = reads();
	clock.offsetMs += 10 * MINUTE;
	await manager!.recover();
	await manager!.recover();
	expect(reads()).toBe(deliveredReads);
	expect(terminal).toEqual(["late answer"]);
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`]);
	expect(failures).toEqual([]);
	expect(port.sends).toHaveLength(1);
});

test("a late answer replayed after a crash and restart reuses the trigger's terminal slot and posts once", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, first } = await settledPendingTurn(port);
	port.pending.delete(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "late answer");
	clock.offsetMs += 2 * MINUTE;

	// Stands in for the server lifecycle: the terminal part claims the trigger's
	// slot and writes one ledger row under an id derived from the trigger.
	const identities: string[] = [];
	const lateManager = (crashAfterDelivery: boolean) =>
		new PersonaSessionManager({
			database: database!,
			port,
			instanceId: "instance-test",
			repo: join(home, "workspace"),
			submissionRetryDelayMs: 1,
			log: (line) => logs.push(line),
			now: () => Date.now() + clock.offsetMs,
			onTurnStart: ({ trigger }) => ({
				text: trigger.body,
				onTerminal: ({ turn, text }) => {
					identities.push(`${turn.opRef}|${turn.triggerMessageId}`);
					const deliveryId = `terminal:${turn.triggerMessageId}:0`;
					database!.transaction((tx) => {
						if (database!.inbox.claimTerminal(tx, turn.opRef, 0, deliveryId) !== deliveryId) return;
						database!.outbox.create(tx, {
							deliveryId,
							turnId: turn.opRef,
							originKey: KEY,
							payloadJson: JSON.stringify({ origin: ORIGIN, role: "assistant", text, final: true }),
						});
					});
					if (crashAfterDelivery) throw new Error("crashed before the watch was cleared");
				},
			}),
		});
	await manager!.stop();
	manager = lateManager(true);
	await manager.recover();
	expect(logs.some((line) => line.startsWith("terminal_text_late_probe_failed"))).toBe(true);
	expect(lateWatch(first.opRef)).toBeDefined();

	await manager.stop();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = lateManager(false);
	await manager.recover();
	expect(lateWatch(first.opRef)).toBeUndefined();
	// The replay carried the same turn identity, so its delivery collided with the first one.
	expect(identities).toEqual([`${first.opRef}|m-1`, `${first.opRef}|m-1`]);
	const answers = database!.outbox
		.list({})
		.filter((row) => row.originKey === KEY && JSON.parse(row.payloadJson).text === "late answer");
	expect(answers.map((row) => row.deliveryId)).toEqual(["terminal:m-1:0"]);
});

test("a result that never arrives ends the late watch at the deadline with one final notice", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, holds, first } = await settledPendingTurn(port);
	const reads = () => port.statusReads.filter((read) => read.opRef === first.opRef).length;
	const settledReads = reads();
	for (let minute = 3; minute <= TERMINAL_TEXT_LATE_DEADLINE_MS / MINUTE + 1; minute++) {
		clock.offsetMs = minute * MINUTE;
		await manager!.recover();
	}
	expect(lateWatch(first.opRef)).toBeUndefined();
	expect(terminal).toEqual([]);
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`, `${TERMINAL_TEXT_LOST}:m-1`]);
	// Backed off: a handful of probes across the whole deadline, not one per sweep.
	const probes = reads() - settledReads;
	expect(probes).toBeGreaterThanOrEqual(3);
	expect(probes).toBeLessThanOrEqual(8);
	expect(
		logs.some(
			(line) =>
				line.startsWith("terminal_text_late_expired") && line.includes(first.opRef) && line.includes("reason=deadline"),
		),
	).toBe(true);

	// The watch is gone: a result saved afterwards is no longer posted.
	port.pending.delete(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "too late");
	clock.offsetMs += 10 * MINUTE;
	await manager!.recover();
	expect(terminal).toEqual([]);
	expect(reads() - settledReads).toBe(probes);
});

test("a result the runtime proves lost ends the late watch early with the final notice", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, holds, first } = await settledPendingTurn(port);
	port.pending.delete(first.opRef);
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs += 2 * MINUTE;
	await manager!.recover();
	expect(lateWatch(first.opRef)).toBeUndefined();
	expect(terminal).toEqual([]);
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`, `${TERMINAL_TEXT_LOST}:m-1`]);
	expect(
		logs.some((line) => line.startsWith("terminal_text_late_expired") && line.includes("reason=result_lost")),
	).toBe(true);
});

test("a lost output_pending result reads the transcript before posting the unrecoverable notice", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, holds, first } = await caseB(port);
	const report = await port.status({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef });
	port.appendAssistant(first.sessionId, "answer recovered from transcript", report.status.terminalAt!, "stop");
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(terminal).toEqual(["answer recovered from transcript"]);
	expect(holds).toEqual([]);
	expect(logs.some((line) => line.startsWith("terminal_text_unrecoverable"))).toBe(false);
	expect(logs.some((line) => line.startsWith("terminal_text_transcript_recovered"))).toBe(true);
});

test("a lost output_pending result rejects an earlier turn's answer within the skew tolerance", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, first } = await caseB(port);
	const report = await port.status({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef });
	port.appendAssistant(first.sessionId, "answer from an earlier turn", report.status.startedAt! - 1_000, "stop");
	port.appendAssistant(first.sessionId, "[SILENT]", report.status.terminalAt!, "stop");
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(terminal).toHaveLength(1);
	expect(terminal[0]).toContain("was not recoverable");
	expect(logs.some((line) => line.startsWith("terminal_text_transcript_recovered"))).toBe(false);
});

test("a lost output_pending result still ignores a silent transcript row", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, terminal, first } = await caseB(port);
	const report = await port.status({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef });
	port.appendAssistant(first.sessionId, "[SILENT]", report.status.terminalAt!, "stop");
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(terminal).toHaveLength(1);
	expect(terminal[0]).toContain("was not recoverable");
});

test("a lost output_pending result still ignores a silent transcript reply with prose and no attachment", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, terminal, first } = await caseB(port);
	const report = await port.status({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef });
	port.appendAssistant(first.sessionId, "[SILENT] routine note", report.status.terminalAt!, "stop");
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(terminal).toHaveLength(1);
	expect(terminal[0]).toContain("was not recoverable");
});

test("a lost output_pending result recovers a silent transcript reply that carries MEDIA", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, holds, first } = await caseB(port);
	const report = await port.status({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef });
	const reply = "[SILENT] routine note\nMEDIA:/absolute/report.txt";
	port.appendAssistant(first.sessionId, reply, report.status.terminalAt!, "stop");
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(terminal).toEqual([reply]);
	expect(holds).toEqual([]);
	expect(logs.some((line) => line.startsWith("terminal_text_unrecoverable"))).toBe(false);
	expect(logs.some((line) => line.startsWith("terminal_text_transcript_recovered"))).toBe(true);
});

test.each(
	[
		"[SILENT] routine note\nMEDIA:/absolute/report.txt",
		"MEDIA:/absolute/report.txt\n[SILENT] routine note",
		"[SILENT] routine note\n[BREAK]\nMEDIA:/absolute/report.txt",
		"[SHUTUP]\nMEDIA:/absolute/report.txt",
	].flatMap((late) => [
		{ late, speechGated: true },
		{ late, speechGated: false },
	]),
)("transcript recovery skips a later row only when the speech gate drops it: %j", async ({ late, speechGated }) => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, terminal, first } = await caseB(port);
	const raw = new Database(join(home, "gateway.db"));
	raw
		.query("UPDATE inbound_messages SET engagement_json = ? WHERE turn_op_ref = ?")
		.run(JSON.stringify({ group: true, mentioned: false, speechGated }), first.opRef);
	raw.close();
	const report = await port.status({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef });
	port.appendAssistant(first.sessionId, "earlier answer", report.status.terminalAt!, "stop");
	port.appendAssistant(first.sessionId, late, report.status.terminalAt!, "stop");
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs = OLD_IDLE_REGISTRY_AGE_MS + MINUTE;
	await manager!.tick(KEY);
	expect(terminal).toEqual([speechGated ? "earlier answer" : late]);
});

test("a late watch reads the transcript before posting the final lost notice", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, terminal, holds, first } = await settledPendingTurn(port);
	const report = await port.status({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef });
	port.appendAssistant(first.sessionId, "late answer recovered from transcript", report.status.terminalAt!, "stop");
	for (let minute = 3; minute <= TERMINAL_TEXT_LATE_DEADLINE_MS / MINUTE + 1; minute++) {
		clock.offsetMs = minute * MINUTE;
		await manager!.recover();
	}
	expect(lateWatch(first.opRef)).toBeUndefined();
	expect(terminal).toEqual(["late answer recovered from transcript"]);
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`]);
});

test("a late watch does not deliver a newer turn's transcript answer as the settled turn's", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, holds, first } = await settledPendingTurn(port);
	const report = await port.status({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef });
	port.appendAssistant(first.sessionId, "answer for a later turn", report.status.terminalAt! + MINUTE, "stop");
	for (let minute = 3; minute <= TERMINAL_TEXT_LATE_DEADLINE_MS / MINUTE + 1; minute++) {
		clock.offsetMs = minute * MINUTE;
		await manager!.recover();
	}
	expect(lateWatch(first.opRef)).toBeUndefined();
	expect(terminal).toEqual([]);
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`, `${TERMINAL_TEXT_LOST}:m-1`]);
	expect(logs.some((line) => line.startsWith("terminal_text_transcript_recovered"))).toBe(false);
});

test("a definitively lost late watch rejects a newer turn's transcript answer before the deadline", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, holds, first } = await settledPendingTurn(port);
	const report = await port.status({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef });
	port.appendAssistant(first.sessionId, "answer for a later turn", report.status.terminalAt! + MINUTE, "stop");
	port.pending.delete(first.opRef);
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	clock.offsetMs += 2 * MINUTE;
	await manager!.recover();
	expect(lateWatch(first.opRef)).toBeUndefined();
	expect(terminal).toEqual([]);
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`, `${TERMINAL_TEXT_LOST}:m-1`]);
	expect(logs.some((line) => line.startsWith("terminal_text_transcript_recovered"))).toBe(false);
});

test("pending and lost late-result notices localize to the conversation language", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const notices: string[] = [];
	const holds: string[] = [];
	const clock = { offsetMs: 0 };
	await harness(port, {}, undefined, {
		now: () => Date.now() + clock.offsetMs,
		onBindHold: ({ reason, notice, trigger }) => {
			holds.push(`${reason}:${trigger.message_id}`);
			notices.push(notice);
		},
	});
	enqueue("m-1", "한국어 질문입니다");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "turn did not start");
	const first = port.sends[0]!;
	port.pending.add(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "");
	port.setActivity(first.sessionId, "idle");
	await manager!.tick(KEY);
	await eventually(() => database!.core.metaGet(`terminal_text_miss:${first.opRef}`) !== undefined, "no first miss");
	clock.offsetMs = 2 * MINUTE;
	await manager!.tick(KEY);
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "turn did not settle");
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`]);
	expect(notices[0]).toBe(KO_CATALOG["turn.completed.text_pending"]);

	for (let minute = 3; minute <= TERMINAL_TEXT_LATE_DEADLINE_MS / MINUTE + 1; minute++) {
		clock.offsetMs = minute * MINUTE;
		await manager!.recover();
	}
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`, `${TERMINAL_TEXT_LOST}:m-1`]);
	expect(notices[1]).toBe(KO_CATALOG["turn.completed.text_lost"]);
});

test("a late-answer watch is retained until the terminal callback delivers", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	let deliver = false;
	const terminal: string[] = [];
	const logs: string[] = [];
	const clock = { offsetMs: 0 };
	await harness(
		port,
		{
			terminal: (text) => {
				terminal.push(text);
				return deliver;
			},
		},
		(line) => logs.push(line),
		{ now: () => Date.now() + clock.offsetMs },
	);
	enqueue("m-1", "question");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "turn did not start");
	const first = port.sends[0]!;
	port.pending.add(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "");
	port.setActivity(first.sessionId, "idle");
	await manager!.tick(KEY);
	await eventually(() => database!.core.metaGet(`terminal_text_miss:${first.opRef}`) !== undefined, "no first miss");
	clock.offsetMs = 2 * MINUTE;
	await manager!.tick(KEY);
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "turn did not settle");

	port.pending.delete(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "late answer");
	clock.offsetMs += 2 * MINUTE;
	await manager!.recover();
	expect(terminal).toEqual(["late answer"]);
	expect(lateWatch(first.opRef)).toMatchObject({ probes: 1 });
	expect(
		logs.some((line) => line.startsWith("terminal_text_late_delivery_pending") && line.includes(first.opRef)),
	).toBe(true);

	deliver = true;
	clock.offsetMs += 10 * MINUTE;
	await manager!.recover();
	expect(terminal).toEqual(["late answer", "late answer"]);
	expect(lateWatch(first.opRef)).toBeUndefined();
});

test("a definitively lost result settles with the unrecoverable notice and starts no late watch", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
	const { clock, terminal, holds, first } = await wedgedHarness(port);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "");
	port.setActivity(first.sessionId, "idle");
	await manager!.tick(KEY);
	await eventually(() => database!.core.metaGet(`terminal_text_miss:${first.opRef}`) !== undefined, "no first miss");
	clock.offsetMs = 2 * MINUTE;
	await manager!.tick(KEY);
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "lost result did not settle");
	expect(terminal).toHaveLength(1);
	expect(terminal[0]).toContain("was not recoverable");
	expect(holds).toEqual([]);
	expect(lateWatch(first.opRef)).toBeUndefined();
});

test("a pending notice the hook refused is re-sent by the late probe before the answer", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	let refuse = true;
	const holds: string[] = [];
	const terminal: string[] = [];
	const clock = { offsetMs: 0 };
	await harness(port, { terminal: (text) => terminal.push(text) }, undefined, {
		now: () => Date.now() + clock.offsetMs,
		onBindHold: ({ reason }) => {
			if (refuse) throw new Error("adapter offline");
			holds.push(reason);
		},
	});
	enqueue("m-1", "question");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "turn did not start");
	const first = port.sends[0]!;
	port.pending.add(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "");
	port.setActivity(first.sessionId, "idle");
	await manager!.tick(KEY);
	await eventually(() => database!.core.metaGet(`terminal_text_miss:${first.opRef}`) !== undefined, "no first miss");
	clock.offsetMs = 2 * MINUTE;
	await manager!.tick(KEY);
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "turn did not settle");
	expect(lateWatch(first.opRef)).toMatchObject({ noticed: false });

	refuse = false;
	await manager!.recover();
	expect(holds).toEqual([TERMINAL_TEXT_PENDING]);
	expect(lateWatch(first.opRef)).toMatchObject({ noticed: true });
	port.pending.delete(first.opRef);
	port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "late answer");
	clock.offsetMs += 2 * MINUTE;
	await manager!.recover();
	expect(holds).toEqual([TERMINAL_TEXT_PENDING]);
	expect(terminal).toEqual(["late answer"]);
});

test("a live session that is busy (not idle) past the bound is never released", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, terminal, first } = await wedgedHarness(port);
	port.stale.add(first.sessionId);
	port.appendAssistant(first.sessionId, "mid-work line");
	port.setActivity(first.sessionId, "tool", Date.now());
	for (const offset of [
		OLD_IDLE_REGISTRY_AGE_MS + MINUTE,
		3 * OLD_IDLE_REGISTRY_AGE_MS,
		12 * OLD_IDLE_REGISTRY_AGE_MS,
	]) {
		clock.offsetMs = offset;
		await manager!.tick(KEY);
	}
	expect(logs.some((line) => line.startsWith("wedged_turn_released"))).toBe(false);
	expect(database?.inbox.turnRow(first.opRef)).toMatchObject({ state: "pending", turn_state: "accepted" });
	expect(port.closes).toHaveLength(0);
	expect(terminal).toEqual([]);
});

test("a silent in-flight turn is failed after the stall deadline and releases a queued lane report", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const clock = { now: Date.now() };
	const logs: string[] = [];
	const failures: Array<{ message: string; forceNotice: boolean | undefined }> = [];
	let interimSeen = false;
	await harness(
		port,
		{
			failure: (message, forceNotice) => failures.push({ message, forceNotice }),
			onFrame: (frame) => {
				if (!frame.assistantText) return;
				interimSeen = true;
				return true;
			},
		},
		(line) => logs.push(line),
		{ now: () => clock.now },
	);
	enqueue("stalled-trigger", "start the lane");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "persona turn did not start");
	const first = port.sends[0]!;
	port.emitAssistant(first.sessionId, "The lane is running", "lane-running", first.opRef);
	await eventually(() => interimSeen, "mid-work frame was not observed before the stall");
	await manager!.reconcile(KEY);
	enqueue("stalled-lane-report", "[lane child] complete", "lane_report");
	await manager!.notifyInbound(KEY);
	expect(port.steers).toHaveLength(0);
	expect(database!.inbox.pendingCount(KEY)).toBe(2);
	port.setActivity(first.sessionId, "tool", clock.now);

	const readsBeforeStall = port.statusReads.length;
	port.emitStall(first.sessionId);
	await eventually(() => port.statusReads.length > readsBeforeStall, "stall did not check operation status");
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
	expect(port.closes).toHaveLength(0);

	clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS - 1;
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
	expect(port.closes).toHaveLength(0);
	expect(failures).toEqual([]);

	clock.now += 1;
	await manager!.tick(KEY);
	await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "stalled turn did not close");
	await eventually(() => port.sends.length === 2, "queued lane report did not start after cutoff");
	expect(database!.inbox.turnRow(first.opRef)?.terminal_delivery_id).toBe(JSON.stringify({ none: "turn_failed" }));
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
	expect(port.closes.map((close) => close.sessionId)).toEqual([first.sessionId]);
	expect(port.sends[1]?.text).toContain("[lane child] complete");
	expect(failures).toEqual([
		{
			message: expect.stringContaining("no terminal event before the stall deadline"),
			forceNotice: true,
		},
	]);
	expect(logs.some((line) => line.startsWith("stalled_turn_cutoff ") && line.includes(first.opRef))).toBe(true);
	port.complete(port.sends[1]!.opRef, "report received");
	await eventually(() => database!.inbox.pendingCount(KEY) === 0, "lane report did not settle after cutoff");
});

function stalledExitProofKey(opRef: string): string {
	return `stalled-turn-exit:${createHash("sha256")
		.update(JSON.stringify([opRef]))
		.digest("hex")}`;
}

/** Crash after positive exit, but before the failure receipt/completion transaction. */
async function durableExitFixture(outcome: "terminated" | "already_gone" | "async", answer?: string) {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const clock = { now: 10_000 };
	const timers = new Map<object, { work: () => void; delay: number }>();
	const timing = {
		now: () => clock.now,
		setTimeout: (work: () => void, delay: number) => {
			const id = {};
			timers.set(id, { work, delay });
			return id;
		},
		clearTimeout: (id: unknown) => {
			timers.delete(id as object);
		},
	};
	let noticeAttempts = 0;
	await harness(
		port,
		{
			failure: () => {
				noticeAttempts++;
				throw new Error("injected crash before durable failure receipt");
			},
		},
		undefined,
		timing,
	);
	enqueue("durable-exit-original", "execute exactly once");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	if (answer) {
		port.appendAssistant(first.sessionId, answer, Date.now(), "stop");
		port.emitAssistant(first.sessionId, answer, "held-answer", first.opRef);
		await manager!.tick(KEY);
	}
	port.setActivity(first.sessionId, "tool", clock.now);
	port.emitStall(first.sessionId);
	await manager!.reconcile(KEY);
	clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
	let terminationAttempts = 0;
	port.terminateHost = async (input) => {
		terminationAttempts++;
		if (input.shouldTerminate) expect(await input.shouldTerminate()).toBe(true);
		if (outcome === "async" && terminationAttempts === 1) return { outcome: "terminating", pid: 123 };
		return outcome === "already_gone" ? { outcome: "already_gone" } : { outcome: "terminated", pid: 123 };
	};
	await manager!.tick(KEY).catch(() => {});
	if (outcome === "async") {
		expect(noticeAttempts).toBe(0);
		expect(database!.core.metaGet(stalledExitProofKey(first.opRef))).toBeUndefined();
		const recheck = [...timers].find(([, timer]) => timer.delay === 1_000);
		expect(recheck).toBeDefined();
		timers.delete(recheck![0]);
		recheck![1].work();
		await manager!.reconcile(KEY).catch(() => {});
	}
	expect(noticeAttempts).toBeGreaterThan(0);
	expect(database!.inbox.turnRow(first.opRef)).toMatchObject({
		state: "pending",
		turn_state: "accepted",
		bound_session_id: first.sessionId,
		turn_epoch: 0,
	});
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	const proofKey = stalledExitProofKey(first.opRef);
	const proof = database!.core.metaGet(proofKey);
	expect(proof, "confirmed exit must be durable before onFailure can throw").toBeDefined();
	const failures: string[] = [];
	const recovered: string[] = [];
	const terminal: string[] = [];
	const status = port.status.bind(port);
	async function reopen(observation: "unknown" | "unavailable" | "terminal" = "unknown") {
		// stop() only tears down actor resources: no drain or completion is allowed here.
		await manager!.stop();
		expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
		database!.close();
		database = await Store.open(join(home, "gateway.db"));
		registerFixtureBindings(port);
		port.status = async (input) => {
			if (input.opRef !== first.opRef || observation === "terminal") return await status(input);
			if (observation === "unavailable") throw endpointStale();
			return { ...(await status(input)), status: { status: "unknown" as const } };
		};
		manager = new PersonaSessionManager({
			database,
			port,
			instanceId: "instance-test",
			repo: join(home, "workspace"),
			...timing,
			onTurnStart: ({ trigger }) => ({
				text: trigger.body,
				onFailure: ({ error, recoveredText, forceFailureNotice }) => {
					if (recoveredText && !forceFailureNotice) recovered.push(recoveredText);
					failures.push(error.message);
				},
				onTerminal: ({ text }) => {
					terminal.push(text);
				},
			}),
		});
	}
	return {
		port,
		first,
		proofKey,
		proof: proof!,
		recovered,
		failures,
		terminal,
		reopen,
		terminationAttempts: () => terminationAttempts,
	};
}

test("confirmed exit restores a stop-concluded answer once after Store reopen", async () => {
	const f = await durableExitFixture("async", "The replicas are ready.");
	await f.reopen("unknown");
	await manager!.recover();
	await manager!.tick(KEY);
	await manager!.recover();
	expect(f.recovered).toEqual(["The replicas are ready."]);
	expect(f.port.sends).toHaveLength(1);
});

for (const workerAnswer of [undefined, "The complete worker answer."])
	test(`terminal reconciliation preserves the stalled stop answer unless worker output is proven (${workerAnswer !== undefined})`, async () => {
		const answer = "The replicas are ready.";
		const f = await durableExitFixture("terminated", answer);
		await f.reopen("terminal");
		f.port.seedOperation(f.first.opRef, f.first.sessionId, "terminal_ok", workerAnswer ?? "");
		if (workerAnswer === undefined)
			f.port.fetchWorkerOutput = async () => ({ status: "unavailable", code: "output_unavailable" });
		const answerKey = `${f.proofKey}:answer`;
		expect(database!.core.metaGet(answerKey)).toBeDefined();
		await manager!.recover();
		await manager!.tick(KEY);
		expect(f.terminal).toEqual([workerAnswer ?? answer]);
		expect(f.failures).toEqual([]);
		expect(database!.inbox.turnRow(f.first.opRef)?.turn_state).toBe("done");
		expect(database!.core.metaGet(answerKey)).toBeUndefined();
		expect(database!.core.metaGet(f.proofKey)).toBeUndefined();
		await manager!.recover();
		await manager!.tick(KEY);
		expect(f.terminal).toEqual([workerAnswer ?? answer]);
		expect(f.port.sends).toHaveLength(1);
	});

test("terminal failed after confirmed stalled exit uses the saved stop answer when the transcript is unavailable after Store reopen", async () => {
	const answer = "The replicas are ready.";
	const f = await durableExitFixture("terminated", answer);
	await f.reopen("terminal");
	f.port.seedOperation(f.first.opRef, f.first.sessionId, "failed", "");
	f.port.fetchAssistantSince = async () => {
		throw new Error("endpoint_stale: session is not live");
	};
	const answerKey = `${f.proofKey}:answer`;
	expect(database!.core.metaGet(answerKey)).toBeDefined();
	await manager!.recover();
	await manager!.tick(KEY);
	expect(f.recovered).toEqual([answer]);
	expect(f.failures).toHaveLength(1);
	expect(f.terminal).toEqual([]);
	expect(database!.inbox.turnRow(f.first.opRef)?.turn_state).toBe("done");
	expect(database!.core.metaGet(answerKey)).toBeUndefined();
	expect(database!.core.metaGet(f.proofKey)).toBeUndefined();
});

for (const outcome of ["terminated", "already_gone", "async"] as const)
	for (const observation of ["unknown", "unavailable"] as const)
		test(`durable stalled-host exit survives pre-settlement Store reopen (${outcome}, ${observation})`, async () => {
			const f = await durableExitFixture(outcome);
			const attempts = f.terminationAttempts();
			const resumes = f.port.resumes.length;
			const binds = f.port.binds.length;
			await f.reopen(observation);
			await manager!.recover();
			await manager!.tick(KEY);
			expect(database!.inbox.turnRow(f.first.opRef)).toMatchObject({
				turn_state: "done",
				terminal_delivery_id: JSON.stringify({ none: "turn_failed" }),
			});
			expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
			expect(database!.core.metaGet(f.proofKey)).toBeUndefined();
			await manager!.recover();
			await manager!.tick(KEY);
			expect(f.failures).toHaveLength(1);
			expect(f.terminal).toEqual([]);
			expect(f.terminationAttempts()).toBe(attempts);
			expect(f.port.resumes).toHaveLength(resumes);
			expect(f.port.binds).toHaveLength(binds);
			expect(f.port.sends).toHaveLength(1);
			enqueue("durable-exit-next", "new work after confirmed exit");
			await manager!.notifyInbound(KEY);
			expect(f.port.sends).toHaveLength(2);
			expect(f.port.sends[1]).toMatchObject({ sessionId: "session-e1", text: "new work after confirmed exit" });
		});

test("durable stalled-host exit retry preserves native submission retry and consumes the old proof after Store reopen", async () => {
	const f = await durableExitFixture("terminated");
	await manager!.stop();
	f.port.fail(f.first.opRef, "Prompt submission failed.", SUBMISSION_BUSY);
	await f.reopen("terminal");
	await manager!.recover();
	expect(database!.inbox.pendingOldest(KEY)).toMatchObject({
		message_id: "durable-exit-original",
		state: "pending",
		turn_state: null,
		turn_op_ref: null,
		turn_epoch: null,
		bound_session_id: null,
	});
	expect(database!.inbox.turnRow(f.first.opRef)).toBeUndefined();
	expect(freshTurnAttempt(database!, KEY, 0, "durable-exit-original")).toBe(1);
	expect(database!.core.metaGet(f.proofKey)).toBeUndefined();
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(f.failures).toEqual([]);
	expect(f.terminal).toEqual([]);
	expect(f.port.sends).toHaveLength(1);
});

test("durable stalled-host exit retry rolls back proof, trigger and attempt together before commit", async () => {
	const f = await durableExitFixture("terminated");
	await manager!.stop();
	const before = database!.inbox.turnRow(f.first.opRef);
	expect(freshTurnAttempt(database!, KEY, 0, "durable-exit-original")).toBe(0);
	expect(() =>
		database!.transaction((tx) => {
			expect(retryInboundTurn(database!, tx, f.first.opRef)).toBe(1);
			expect(database!.inbox.turnRow(f.first.opRef)).toBeUndefined();
			expect(freshTurnAttempt(database!, KEY, 0, "durable-exit-original")).toBe(1);
			expect(database!.core.metaGet(f.proofKey)).toBeUndefined();
			throw new Error("rollback exit retry");
		}),
	).toThrow("rollback exit retry");
	expect(database!.inbox.turnRow(f.first.opRef)).toEqual(before);
	expect(freshTurnAttempt(database!, KEY, 0, "durable-exit-original")).toBe(0);
	expect(database!.core.metaGet(f.proofKey)).toBe(f.proof);
	expect(database!.transaction((tx) => retryInboundTurn(database!, tx, f.first.opRef))).toBe(1);
	expect(database!.inbox.pendingOldest(KEY)).toMatchObject({
		state: "pending",
		turn_state: null,
		turn_op_ref: null,
		bound_session_id: null,
	});
	expect(freshTurnAttempt(database!, KEY, 0, "durable-exit-original")).toBe(1);
	expect(database!.core.metaGet(f.proofKey)).toBeUndefined();
});

for (const mismatch of [
	"opRef",
	"sessionId",
	"epoch",
	"repo",
	"originKey",
	"authority",
	"version",
	"outcome",
	"malformed",
] as const)
	test(`durable stalled-host exit retry preserves ${mismatch} proof`, async () => {
		const f = await durableExitFixture("terminated");
		await manager!.stop();
		const proof = JSON.parse(f.proof);
		if (mismatch === "authority") proof.authority = { ...proof.authority, identity: "foreign-broker" };
		else if (mismatch === "version" || mismatch === "epoch") proof[mismatch] = 99;
		else if (mismatch !== "malformed") proof[mismatch] = "foreign-or-unconfirmed";
		const poisoned = mismatch === "malformed" ? "{broken-json" : JSON.stringify(proof);
		database!.transaction(() => database!.core.metaSet(f.proofKey, poisoned));
		expect(database!.transaction((tx) => retryInboundTurn(database!, tx, f.first.opRef))).toBe(1);
		expect(database!.inbox.turnRow(f.first.opRef)).toBeUndefined();
		expect(database!.core.metaGet(f.proofKey)).toBe(poisoned);
	});

test("durable stalled-host exit retry preserves proof after persisted broker authority changes", async () => {
	const f = await durableExitFixture("terminated");
	await manager!.stop();
	const authority = database!.bindings.authority!;
	database!.transaction((tx) => database!.bindings.setAuthority(tx, { ...authority, identity: "replacement-broker" }));
	expect(database!.transaction((tx) => retryInboundTurn(database!, tx, f.first.opRef))).toBe(1);
	expect(database!.inbox.turnRow(f.first.opRef)).toBeUndefined();
	expect(database!.core.metaGet(f.proofKey)).toBe(f.proof);
});

test("durable stalled-host exit retry rejects quarantine without changing proof, trigger or attempt", async () => {
	const f = await durableExitFixture("terminated");
	await manager!.stop();
	const before = database!.inbox.turnRow(f.first.opRef);
	const authority = database!.bindings.authority!;
	database!.transaction((tx) =>
		database!.bindings.cutoverBrokerAuthority(tx, {
			expectedAuthority: authority,
			targetAuthority: { ...authority, identity: "cutover-broker" },
			evidence: "test-only verified cutover snapshot",
			disposition: "quarantine",
		}),
	);
	expect(database!.bindings.isQuarantined("inbound", "durable-exit-original")).toBe(true);
	expect(() => database!.transaction((tx) => retryInboundTurn(database!, tx, f.first.opRef))).toThrow(
		BrokerAuthorityError,
	);
	expect(database!.inbox.turnRow(f.first.opRef)).toEqual(before);
	expect(freshTurnAttempt(database!, KEY, 0, "durable-exit-original")).toBe(0);
	expect(database!.core.metaGet(f.proofKey)).toBe(f.proof);
});

test("durable stalled-host exit retry preserves proof when requeue changes zero rows", async () => {
	const f = await durableExitFixture("terminated");
	await manager!.stop();
	const before = database!.inbox.turnRow(f.first.opRef);
	const requeue = database!.inbox.turnRequeue;
	let calls = 0;
	database!.inbox.turnRequeue = (_tx, opRef) => {
		calls++;
		expect(opRef).toBe(f.first.opRef);
		return 0;
	};
	try {
		expect(database!.transaction((tx) => retryInboundTurn(database!, tx, f.first.opRef))).toBe(1);
	} finally {
		database!.inbox.turnRequeue = requeue;
	}
	expect(calls).toBe(1);
	expect(database!.inbox.turnRow(f.first.opRef)).toEqual(before);
	expect(database!.core.metaGet(f.proofKey)).toBe(f.proof);
});

test("durable stalled-host exit yields to exact original readable native terminal and consumes proof", async () => {
	const f = await durableExitFixture("terminated");
	f.port.seedOperation(f.first.opRef, f.first.sessionId, "terminal_ok", "exact original output after crash");
	await f.reopen("terminal");
	await manager!.recover();
	await manager!.tick(KEY);
	await manager!.recover();
	expect(f.terminal).toEqual(["exact original output after crash"]);
	expect(f.failures).toEqual([]);
	expect(database!.inbox.turnRow(f.first.opRef)?.turn_state).toBe("done");
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(database!.core.metaGet(f.proofKey)).toBeUndefined();
	expect(f.port.sends).toHaveLength(1);
});

for (const mismatch of [
	"opRef",
	"sessionId",
	"epoch",
	"repo",
	"originKey",
	"authority",
	"version",
	"outcome",
	"malformed",
] as const)
	test(`durable stalled-host exit rejects ${mismatch} proof after Store reopen`, async () => {
		const f = await durableExitFixture("terminated");
		const proof = JSON.parse(f.proof);
		if (mismatch === "authority") proof.authority = { ...proof.authority, identity: "foreign-broker" };
		else if (mismatch === "version" || mismatch === "epoch") proof[mismatch] = 99;
		else if (mismatch !== "malformed") proof[mismatch] = "foreign-or-unconfirmed";
		const poisoned = mismatch === "malformed" ? "{broken-json" : JSON.stringify(proof);
		database!.transaction(() => database!.core.metaSet(f.proofKey, poisoned));
		const attempts = f.terminationAttempts();
		await f.reopen("unavailable");
		await manager!.recover();
		await manager!.tick(KEY);
		expect(database!.inbox.turnRow(f.first.opRef)?.turn_state).toBe("accepted");
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
		expect(database!.core.metaGet(f.proofKey)).toBe(poisoned);
		expect(f.failures).toEqual([]);
		expect(f.terminal).toEqual([]);
		expect(f.terminationAttempts()).toBe(attempts);
		expect(f.port.sends).toHaveLength(1);
	});

for (const outcome of ["refused", "terminating", "throw"] as const)
	test(`durable stalled-host exit never persists an unconfirmed ${outcome} outcome`, async () => {
		const port = new ScriptedSessionPort();
		const clock = { now: 10_000 };
		const failures: string[] = [];
		await harness(
			port,
			{
				failure: (message) => {
					failures.push(message);
				},
			},
			undefined,
			{
				now: () => clock.now,
				setTimeout: () => ({}),
				clearTimeout: () => {},
			},
		);
		enqueue("durable-exit-unconfirmed", "do not infer producer death");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		port.setActivity(first.sessionId, "tool", clock.now);
		port.emitStall(first.sessionId);
		await manager!.reconcile(KEY);
		clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
		let attempts = 0;
		port.terminateHost = async (input) => {
			attempts++;
			expect(await input.shouldTerminate?.()).toBe(true);
			if (outcome === "throw") throw new Error("termination outcome unavailable");
			return outcome === "terminating"
				? { outcome: "terminating", pid: 123 }
				: { outcome: "refused", reason: "process_identity_changed" };
		};
		await manager!.tick(KEY);
		expect(attempts).toBe(1);
		expect(database!.core.metaGet(stalledExitProofKey(first.opRef))).toBeUndefined();
		expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
		expect(failures).toEqual([]);
	});

test("durable stalled-host exit rejects proof when persisted broker authority changes", async () => {
	const f = await durableExitFixture("terminated");
	await f.reopen("unavailable");
	const authority = database!.bindings.authority!;
	database!.transaction((tx) => database!.bindings.setAuthority(tx, { ...authority, identity: "replacement-broker" }));
	await manager!.recover().catch(() => {});
	await manager!.tick(KEY).catch(() => {});
	expect(database!.inbox.turnRow(f.first.opRef)?.turn_state).toBe("accepted");
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(database!.core.metaGet(f.proofKey)).toBe(f.proof);
	expect(f.failures).toEqual([]);
	expect(f.port.sends).toHaveLength(1);
});

test("durable stalled-host exit stays quarantined after broker cutover", async () => {
	const f = await durableExitFixture("terminated");
	await f.reopen("unavailable");
	const authority = database!.bindings.authority!;
	database!.transaction((tx) =>
		database!.bindings.cutoverBrokerAuthority(tx, {
			expectedAuthority: authority,
			targetAuthority: { ...authority, identity: "cutover-broker" },
			evidence: "test-only verified cutover snapshot",
			disposition: "quarantine",
		}),
	);
	expect(database!.bindings.isQuarantined("inbound", "durable-exit-original")).toBe(true);
	await manager!.recover();
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(f.first.opRef)?.turn_state).toBe("accepted");
	expect(database!.core.metaGet(f.proofKey)).toBe(f.proof);
	expect(f.failures).toEqual([]);
	expect(f.terminal).toEqual([]);
	expect(f.port.sends).toHaveLength(1);
});

test("durable stalled-host exit completion, rotation and proof consumption roll back together", async () => {
	const f = await durableExitFixture("already_gone");
	await f.reopen();
	const rotate = database!.bindings.rotateEpoch.bind(database!.bindings);
	database!.bindings.rotateEpoch = () => {
		throw new Error("injected exit rotation failure");
	};
	await manager!.recover().catch(() => {});
	await manager!.tick(KEY).catch(() => {});
	expect(database!.inbox.turnRow(f.first.opRef)?.turn_state).toBe("accepted");
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(database!.core.metaGet(f.proofKey)).toBe(f.proof);
	database!.bindings.rotateEpoch = rotate;
	await manager!.recover();
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(f.first.opRef)?.turn_state).toBe("done");
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
	expect(database!.core.metaGet(f.proofKey)).toBeUndefined();
});

test("durable stalled-host exit from reset-retired epoch cannot rotate or close its replacement", async () => {
	const f = await durableExitFixture("terminated");
	await manager!.stop();
	database!.transaction((tx) => database!.bindings.rotateEpoch(tx, KEY));
	await f.reopen();
	await manager!.recover();
	await manager!.tick(KEY);
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
	enqueue("durable-exit-replacement", "replacement epoch");
	await manager!.notifyInbound(KEY);
	const replacement = f.port.sends[1]!;
	expect(replacement).toMatchObject({ sessionId: "session-e1", text: "replacement epoch" });
	await manager!.recover();
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(replacement.opRef)?.turn_state).toBe("accepted");
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 1, sessionId: replacement.sessionId });
	expect(f.port.sends.filter((send) => send.opRef === f.first.opRef)).toHaveLength(1);
});

test("durable stalled-host exit confirms reset-retired original before cleanup and survives reopen", async () => {
	const port = new ScriptedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const clock = { now: 10_000 };
	const timers = new Map<object, { work: () => void; delay: number }>();
	const timing = {
		now: () => clock.now,
		setTimeout: (work: () => void, delay: number) => {
			const id = {};
			timers.set(id, { work, delay });
			return id;
		},
		clearTimeout: (id: unknown) => {
			timers.delete(id as object);
		},
	};
	const failures: string[] = [];
	await harness(
		port,
		{
			failure: (message) => {
				failures.push(message);
			},
		},
		undefined,
		timing,
	);
	enqueue("retired-confirm-original", "original producer");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	const tail = port.tailsOf(first.sessionId)[0]!;
	port.setActivity(first.sessionId, "tool", clock.now);
	port.emitStall(first.sessionId);
	await manager!.reconcile(KEY);
	clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
	let confirmed = false;
	let attempts = 0;
	port.terminateHost = async (input) => {
		attempts++;
		expect(input.sessionId).toBe(first.sessionId);
		if (!confirmed) {
			expect(await input.shouldTerminate?.()).toBe(true);
			return { outcome: "terminating", pid: 123 };
		}
		return { outcome: "already_gone" };
	};
	await manager!.tick(KEY);
	await manager!.reset(KEY, JSON.stringify(ORIGIN));
	enqueue("retired-confirm-replacement", "replacement remains running");
	await manager!.notifyInbound(KEY);
	// A signalled-but-unconfirmed host intentionally holds replacement admission.
	expect(port.sends).toHaveLength(1);
	const proofKey = stalledExitProofKey(first.opRef);
	const close = tail.close.bind(tail);
	let interrupted = false;
	tail.close = async () => {
		interrupted = true;
		expect(database!.core.metaGet(proofKey), "retired confirmation must precede cleanup").toBeDefined();
		throw new Error("injected retired cleanup crash");
	};
	const status = port.status.bind(port);
	port.status = async (input) =>
		input.opRef === first.opRef
			? { ...(await status(input)), status: { status: "unknown" as const } }
			: await status(input);
	confirmed = true;
	const recheck = [...timers].find(([, timer]) => timer.delay === 1_000);
	expect(recheck).toBeDefined();
	timers.delete(recheck![0]);
	recheck![1].work();
	await manager!.reconcile(KEY).catch(() => {});
	expect(database!.core.metaGet(proofKey), "reset must not discard original positive exit").toBeDefined();
	expect(interrupted).toBe(true);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
	tail.close = close;
	await manager!.stop();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		...timing,
	});
	await manager!.recover();
	await manager!.tick(KEY);
	await manager!.recover();
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	expect(database!.core.metaGet(proofKey)).toBeUndefined();
	await manager!.notifyInbound(KEY);
	const replacement = port.sends[1]!;
	expect(replacement).toMatchObject({ sessionId: "session-e1", text: "replacement remains running" });
	await manager!.recover();
	await manager!.tick(KEY);
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 1, sessionId: replacement.sessionId });
	expect(database!.inbox.turnRow(replacement.opRef)?.turn_state).toBe("accepted");
	expect(attempts).toBe(2);
	expect(failures).toEqual([]);
	expect(port.sends).toHaveLength(2);
});

for (const foreignStatus of ["unknown", "in_flight"] as const)
	test(`durable stalled-host exit holds direct foreign ${foreignStatus} status until original terminal`, async () => {
		const port = new ScriptedSessionPort();
		const clock = { now: 10_000 };
		const failures: string[] = [];
		const terminal: string[] = [];
		await harness(
			port,
			{
				failure: (message) => {
					failures.push(message);
				},
				terminal: (text) => {
					terminal.push(text);
				},
			},
			undefined,
			{ now: () => clock.now, setTimeout: () => ({}), clearTimeout: () => {} },
		);
		enqueue("foreign-confirm-original", "original output only");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		port.setActivity(first.sessionId, "tool", clock.now);
		port.emitStall(first.sessionId);
		await manager!.reconcile(KEY);
		clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
		let exited = false;
		const status = port.status.bind(port);
		port.status = async (input) => {
			const report = await status(input);
			return exited ? { ...report, operationRef: "foreign-operation", status: { status: foreignStatus } } : report;
		};
		port.terminateHost = async (input) => {
			expect(await input.shouldTerminate?.()).toBe(true);
			exited = true;
			return { outcome: "terminated", pid: 123 };
		};
		await manager!.tick(KEY);
		expect(exited).toBe(true);
		expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
		expect(database!.core.metaGet(stalledExitProofKey(first.opRef))).toBeDefined();
		expect(failures).toEqual([]);
		port.status = status;
		port.seedOperation(first.opRef, first.sessionId, "terminal_ok", "exact original terminal after foreign report");
		await manager!.tick(KEY);
		await manager!.tick(KEY);
		expect(terminal).toEqual(["exact original terminal after foreign report"]);
		expect(failures).toEqual([]);
		expect(database!.core.metaGet(stalledExitProofKey(first.opRef))).toBeUndefined();
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
		expect(port.sends).toHaveLength(1);
	});

test("a terminal operation found after host exit is not failed", async () => {
	const port = new ScriptedSessionPort();
	const clock = { now: Date.now() };
	const failures: Array<{ message: string; forceNotice: boolean | undefined }> = [];
	await harness(port, { failure: (message, forceNotice) => failures.push({ message, forceNotice }) }, undefined, {
		now: () => clock.now,
	});
	enqueue("terminal-before-cutoff", "finish the current turn");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "persona turn did not start");
	const send = port.sends[0]!;
	port.setActivity(send.sessionId, "tool", clock.now);
	const readsBeforeStall = port.statusReads.length;
	port.emitStall(send.sessionId);
	await eventually(() => port.statusReads.length > readsBeforeStall, "stall did not check operation status");

	clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
	port.beforeTerminateHost = ({ sessionId }) => {
		port.seedOperation(send.opRef, sessionId, "terminal_ok", "completed during host inspection");
		port.setSessionState(sessionId, { live: false });
	};
	await manager!.tick(KEY);
	expect(database!.inbox.turnRow(send.opRef)?.turn_state).toBe("accepted");
	expect(port.closes).toHaveLength(0);
	expect(failures).toEqual([]);

	port.complete(send.opRef, "the operation completed before the cutoff");
	await eventually(
		() => database!.inbox.turnRow(send.opRef)?.turn_state === "done",
		"terminal operation was not reconciled",
	);
	expect(port.closes).toHaveLength(0);
	expect(failures).toEqual([]);
});

test("tail activity that resumes after the stall deadline cancels the cutoff", async () => {
	const port = new ScriptedSessionPort();
	const clock = { now: Date.now() };
	let assistantFrames = 0;
	await harness(
		port,
		{
			onFrame: (frame) => {
				if (!frame.assistantText) return;
				assistantFrames++;
				return true;
			},
		},
		undefined,
		{ now: () => clock.now },
	);
	enqueue("stall-resumed", "continue working");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "persona turn did not start");
	const send = port.sends[0]!;
	port.setActivity(send.sessionId, "tool", clock.now);
	const readsBeforeStall = port.statusReads.length;
	port.emitStall(send.sessionId);
	await eventually(() => port.statusReads.length > readsBeforeStall, "stall did not check operation status");

	clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
	port.beforeRunningJobs = async ({ sessionId }) => {
		port.emitAssistant(sessionId, "The tool is still making progress", "resumed-work", send.opRef);
		await Bun.sleep(5);
	};
	await manager!.tick(KEY);
	await eventually(() => assistantFrames === 1, "resumed tail frame was not delivered");
	await manager!.reconcile(KEY);
	expect(database!.inbox.turnRow(send.opRef)?.turn_state).toBe("accepted");
	expect(port.closes).toHaveLength(0);

	port.complete(send.opRef, "finished normally");
	await eventually(() => database!.inbox.turnRow(send.opRef)?.turn_state === "done", "resumed turn did not finish");
	expect(port.closes).toHaveLength(0);
});

for (const owned of [false, true]) {
	test(`${owned ? "an owned correlated" : "a stray uncorrelated"} agent_end during a stall ${owned ? "cancels" : "keeps"} the cutoff (#733)`, async () => {
		const port = new ScriptedSessionPort();
		const clock = { now: Date.now() };
		await harness(port, {}, undefined, { now: () => clock.now });
		enqueue(`stall-end-${owned}`, "keep working");
		await manager!.notifyInbound(KEY);
		await eventually(() => port.sends.length === 1, "persona turn did not start");
		const send = port.sends[0]!;
		port.setActivity(send.sessionId, "tool", clock.now);
		const readsBeforeStall = port.statusReads.length;
		port.emitStall(send.sessionId);
		await eventually(() => port.statusReads.length > readsBeforeStall, "stall did not check operation status");

		// The operation is still in flight when the end arrives, so status cannot settle it.
		const readsBeforeEnd = port.statusReads.length;
		if (owned) port.emitTurnEnd(send.sessionId, send.opRef, "agent_end");
		else
			for (const tail of port.tailsOf(send.sessionId))
				tail.emit({
					kind: "agent_end",
					rawKind: "agent_end",
					payload: { outcome: { reason: "end_turn" } },
					steerEcho: false,
					idle: true,
				});
		// Either end still wakes a status reconcile.
		await eventually(() => port.statusReads.length > readsBeforeEnd, "agent_end did not reconcile status");
		await manager!.reconcile(KEY);
		expect(database!.inbox.turnRow(send.opRef)?.turn_state).toBe("accepted");

		clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
		let terminations = 0;
		let authorized: boolean | undefined;
		port.terminateHost = async (input) => {
			terminations++;
			authorized = await input.shouldTerminate?.();
			return { outcome: "terminated", pid: 123 };
		};
		if (owned) await manager!.tick(KEY);
		else await manager!.tick(KEY).catch(() => {});
		expect(terminations).toBe(owned ? 0 : 1);
		if (!owned) expect(authorized).toBe(true);
	});
}

test("resumed activity clears an unknown-status recovery hold before a later stall", async () => {
	class UnknownStatusPort extends ScriptedSessionPort {
		unknown = false;

		override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
			const report = await super.status(input);
			return this.unknown ? { ...report, status: { status: "unknown" as const }, summaryCompleted: false } : report;
		}
	}
	const port = new UnknownStatusPort();
	let assistantFrames = 0;
	await harness(port, {
		onFrame: (frame) => {
			if (frame.assistantText) assistantFrames++;
		},
	});
	enqueue("unknown-stall-trigger", "keep working");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "persona turn did not start");
	const first = port.sends[0]!;
	port.unknown = true;

	let statusReads = port.statusReads.length;
	port.emitStall(first.sessionId);
	await eventually(() => port.statusReads.length > statusReads, "first stall did not reconcile unknown status");
	enqueue("unknown-stall-queued", "wait for the current turn", "lane_report");
	await manager!.notifyInbound(KEY);
	port.emitAssistant(first.sessionId, "The operation resumed", "unknown-resumed", first.opRef);
	await eventually(() => assistantFrames === 1, "resumed tail activity was not delivered");

	statusReads = port.statusReads.length;
	port.emitStall(first.sessionId);
	await eventually(() => port.statusReads.length > statusReads, "second stall did not reconcile the current turn");
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
	expect(port.sends).toHaveLength(1);
	expect(port.closes).toHaveLength(0);
	expect(database!.inbox.pendingCount(KEY)).toBe(2);
});

test("a stalled turn with a reply ending in stopReason stop does not post a failure notice (#768)", async () => {
	const port = new ScriptedSessionPort();
	const clock = { now: Date.now() };
	let failureNoticePosted = false;
	await harness(
		port,
		{
			failure: (_message, forceFailureNotice) => {
				failureNoticePosted = forceFailureNotice ?? false;
			},
		},
		undefined,
		{ now: () => clock.now },
	);
	enqueue("stall-stop-reply", "answer with a proper conclusion");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "persona turn did not start");
	const send = port.sends[0]!;
	// Set up the transcript with a reply that ended with stopReason "stop"
	port.appendAssistant(send.sessionId, "Here is my answer", clock.now, "stop");
	port.emitAssistant(send.sessionId, "Here is my answer", "answer-frame", send.opRef);
	await manager!.tick(KEY);

	// Trigger stall without emitting agent_end
	port.setActivity(send.sessionId, "tool", clock.now);
	const statusReads = port.statusReads.length;
	port.emitStall(send.sessionId);
	await eventually(() => port.statusReads.length > statusReads, "stall did not check operation status");

	// Advance time to trigger stall cutoff
	clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
	await manager!.tick(KEY);

	// Verify no failure notice was posted
	expect(failureNoticePosted).toBe(false);
	expect(database!.inbox.turnRow(send.opRef)?.turn_state).toBe("done");
});

test("a steered turn whose host ends it uncorrelated is cut off as answered while its transcript is still readable", async () => {
	// Production shape (yun-gajae 2026-11-11 08:52Z / 2026-11-12 01:02Z): a steer
	// lands mid-turn, the final reply reaches the owned relay, then the host
	// publishes the run's agent_end WITHOUT correlation and never terminalizes the
	// prompt (turn.result stays in_flight). Per #733 that end is not terminal
	// evidence, so the stall cutoff stops the host. The stopReason "stop" proof
	// (#769) must be read before that: a stopped host answers no transcript read.
	class StoppedHostHidesTranscript extends ScriptedSessionPort {
		override async fetchAssistantSince(input: Parameters<ScriptedSessionPort["fetchAssistantSince"]>[0]) {
			if (this.closes.some((closed) => closed.sessionId === input.sessionId))
				throw new Error("gjc sdk session raw reported failure: endpoint_stale");
			return await super.fetchAssistantSince(input);
		}
	}
	const port = new StoppedHostHidesTranscript();
	const clock = { now: Date.now() };
	const failures: Array<boolean | undefined> = [];
	const logs: string[] = [];
	await harness(
		port,
		{ failure: (_message, forceFailureNotice) => failures.push(forceFailureNotice) },
		(line) => logs.push(line),
		{ now: () => clock.now },
	);
	enqueue("steered-root-trigger", "summarize the contract");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "persona turn did not start");
	const send = port.sends[0]!;
	enqueue("steered-root-edit", "edited: also list the owners");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.steers.length === 1, "mid-turn message was not steered");

	port.appendAssistant(send.sessionId, "Here is the summary with owners", clock.now, "stop");
	port.emitAssistant(send.sessionId, "Here is the summary with owners", "steered-answer", send.opRef);
	const readsBeforeEnd = port.statusReads.length;
	for (const tail of port.tailsOf(send.sessionId))
		tail.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, steerEcho: false, idle: true });
	await eventually(() => port.statusReads.length > readsBeforeEnd, "uncorrelated end did not wake a status reconcile");
	expect(database!.inbox.turnRow(send.opRef)?.turn_state).toBe("accepted");

	port.setActivity(send.sessionId, "idle", clock.now);
	const statusReads = port.statusReads.length;
	port.emitStall(send.sessionId);
	await eventually(() => port.statusReads.length > statusReads, "stall did not check operation status");
	clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
	await manager!.tick(KEY);

	await eventually(() => database!.inbox.turnRow(send.opRef)?.turn_state === "done", "stalled turn was not closed");
	expect(port.closes.map((closed) => closed.sessionId)).toContain(send.sessionId);
	expect(failures).toEqual([false]);
	expect(logs.some((line) => line.startsWith("stall_turn_answered_properly "))).toBe(true);
});

test("a stalled turn with interim speech still posts a failure notice", async () => {
	const port = new ScriptedSessionPort();
	const clock = { now: Date.now() };
	let failureNoticePosted = false;
	await harness(
		port,
		{
			failure: (_message, forceFailureNotice) => {
				failureNoticePosted = forceFailureNotice ?? false;
			},
		},
		undefined,
		{ now: () => clock.now },
	);
	enqueue("stall-interim-speech", "start working with interim updates");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "persona turn did not start");
	const send = port.sends[0]!;
	// Emit interim speech without final answer (no stopReason)
	port.emitAssistant(send.sessionId, "Still thinking...", "interim-1", send.opRef);
	await manager!.tick(KEY);

	// Trigger stall without emitting agent_end
	port.setActivity(send.sessionId, "tool", clock.now);
	const statusReads = port.statusReads.length;
	port.emitStall(send.sessionId);
	await eventually(() => port.statusReads.length > statusReads, "stall did not check operation status");

	// Advance time to trigger stall cutoff
	clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
	await manager!.tick(KEY);

	// Verify failure notice was posted (interim speech did not answer the question)
	expect(failureNoticePosted).toBe(true);
	expect(database!.inbox.turnRow(send.opRef)?.turn_state).toBe("done");
});

test("a stalled turn with a reply ending in stopReason error still posts a failure notice", async () => {
	const port = new ScriptedSessionPort();
	const clock = { now: Date.now() };
	let failureNoticePosted = false;
	await harness(
		port,
		{
			failure: (_message, forceFailureNotice) => {
				failureNoticePosted = forceFailureNotice ?? false;
			},
		},
		undefined,
		{ now: () => clock.now },
	);
	enqueue("stall-error-reply", "fail with an error");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "persona turn did not start");
	const send = port.sends[0]!;
	// Set up the transcript with a reply that ended with stopReason "error"
	port.appendAssistant(send.sessionId, "An error occurred", clock.now, "error");
	port.emitAssistant(send.sessionId, "An error occurred", "error-frame", send.opRef);
	await manager!.tick(KEY);

	// Trigger stall without emitting agent_end
	port.setActivity(send.sessionId, "tool", clock.now);
	const statusReads = port.statusReads.length;
	port.emitStall(send.sessionId);
	await eventually(() => port.statusReads.length > statusReads, "stall did not check operation status");

	// Advance time to trigger stall cutoff
	clock.now += STALLED_TURN_TERMINAL_TIMEOUT_MS;
	await manager!.tick(KEY);

	// Verify failure notice was posted (error stopReason is not "stop")
	expect(failureNoticePosted).toBe(true);
	expect(database!.inbox.turnRow(send.opRef)?.turn_state).toBe("done");
});

test("an uncorrelated idle broadcast does not retire a turn with stalled-status polling", async () => {
	class UnknownStatusPort extends ScriptedSessionPort {
		unknown = false;

		override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
			const report = await super.status(input);
			return this.unknown ? { ...report, status: { status: "unknown" as const }, summaryCompleted: false } : report;
		}
	}
	const port = new UnknownStatusPort();
	let idleFrameSeen = false;
	await harness(port, {
		onFrame: (frame) => {
			if (frame.idle && frame.rawKind === "activity") idleFrameSeen = true;
		},
	});
	enqueue("idle-unknown-stall-trigger", "keep working");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "persona turn did not start");
	const first = port.sends[0]!;
	port.unknown = true;

	let statusReads = port.statusReads.length;
	port.emitStall(first.sessionId);
	await eventually(() => port.statusReads.length > statusReads, "first stall did not reconcile unknown status");
	enqueue("idle-unknown-stall-lane", "remain queued", "lane_report");
	await manager!.notifyInbound(KEY);

	statusReads = port.statusReads.length;
	for (const tail of port.tailsOf(first.sessionId))
		tail.emit({ kind: "activity", rawKind: "activity", payload: { state: "idle" }, steerEcho: false, idle: true });
	await eventually(() => idleFrameSeen, "uncorrelated idle broadcast was not delivered");
	await manager!.reconcile(KEY);
	expect(port.statusReads.length).toBeGreaterThan(statusReads);

	statusReads = port.statusReads.length;
	port.emitStall(first.sessionId);
	await eventually(() => port.statusReads.length > statusReads, "second stall did not reconcile the current turn");
	await manager!.reconcile(KEY);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("accepted");
	expect(port.sends).toHaveLength(1);
	expect(port.closes).toHaveLength(0);
	expect(database!.inbox.pendingCount(KEY)).toBe(2);
});

test("an unanswerable liveness probe is not wedge evidence: the turn stays held", async () => {
	class UnanswerablePort extends WedgedSessionPort {
		override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
			if (this.stale.has(input.sessionId)) return { live: undefined, disowned: false };
			return await super.liveness(input);
		}
	}
	// Case A shape: status unreadable, liveness unanswerable.
	const port = new UnanswerablePort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, first } = await wedgedHarness(port);
	port.stale.add(first.sessionId);
	port.appendAssistant(first.sessionId, "answer");
	port.setActivity(first.sessionId, "idle");
	clock.offsetMs = 3 * OLD_IDLE_REGISTRY_AGE_MS;
	await manager!.tick(KEY);
	expect(logs.some((line) => line.startsWith("wedged_turn_released"))).toBe(false);
	expect(database?.inbox.turnRow(first.opRef)).toMatchObject({ state: "pending", turn_state: "accepted" });
	expect(port.closes).toHaveLength(0);
});

test("a throwing liveness probe on a terminal_ok turn with pending output still posts one notice", async () => {
	const port = new WedgedSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const { clock, logs, failures, terminal, holds, first } = await caseB(port);
	port.appendAssistant(first.sessionId, "the real answer");
	port.livenessFails = true;
	clock.offsetMs = 3 * OLD_IDLE_REGISTRY_AGE_MS;
	await manager!.tick(KEY);
	expect(logs.some((line) => line.startsWith("wedged_turn_released"))).toBe(false);
	expect(database!.inbox.turnRow(first.opRef)?.turn_state).toBe("done");
	// A transcript row is not the op's receipt: nothing is posted as its answer.
	expect(terminal).toEqual([]);
	expect(holds).toEqual([`${TERMINAL_TEXT_PENDING}:m-1`]);
	// A completed operation is not relabelled as a failed one by the recovery notice.
	expect(failures).toEqual([]);
});

test("a retired stalled turn terminates its producer and summarizes discarded frames", async () => {
	const port = new ScriptedSessionPort({
		onBind: (input) => `session-e${input.epoch}`,
		onSend: (input, scripted) => {
			if (input.text === "new turn") scripted.complete(input.opRef, "replacement reply");
		},
	});
	const terminal: string[] = [];
	const logs: string[] = [];
	await harness(port, { terminal: (text) => terminal.push(text) }, (line) => logs.push(line));
	enqueue("m-1", "old turn");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "accepted turn did not start before retired stall");
	const send = port.sends[0]!;
	const opRef = latestOpRef;
	await manager?.reset(KEY, JSON.stringify(ORIGIN));
	enqueue("m-2", "new turn");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 2 && terminal.length === 1, "replacement turn did not settle");
	const replacement = port.sends[1]!;
	expect(replacement.sessionId).not.toBe(send.sessionId);
	expect(database!.bindings.getSessionRecord(KEY)?.sessionId).toBe(replacement.sessionId);
	await eventually(() => port.tailsOf(send.sessionId).length === 1, "retired turn did not reattach its tail");
	const tail = port.tailsOf(send.sessionId)[0]!;
	for (let index = 0; index < 3; index++)
		tail.emit({
			kind: "message_end",
			rawKind: "message_end",
			eventId: `stale-${index}`,
			commandId: `command-${opRef}`,
			turnId: `turn-${opRef}`,
			payload: { role: "assistant", content: [{ text: "discarded answer" }] },
			assistantText: "discarded answer",
			steerEcho: false,
			idle: false,
		});
	await eventually(
		() => logs.some((line) => line.startsWith(`stale_output originKey=${KEY}`) && line.includes("action=start")),
		"discarded output start was not summarized",
	);
	expect(logs.filter((line) => line.startsWith(`stale_output originKey=${KEY}`))).toHaveLength(1);
	await Bun.sleep(10);
	port.emitStall(send.sessionId);
	await eventually(
		() => logs.some((line) => line.startsWith(`stale_output originKey=${KEY}`) && line.includes("action=stop")),
		"discarded output stop was not summarized",
	);
	await eventually(
		() =>
			logs.some((line) => line.includes("retired_session_host") && line.includes("reason=stall outcome=terminated")),
		"stalled retired host was not terminated",
	);
	await Bun.sleep(80);
	expect(port.tailsOf(send.sessionId)).toHaveLength(0);
	expect(port.closes.map((close) => close.sessionId)).toEqual([send.sessionId]);
	expect(await port.inspect({ sessionId: send.sessionId, repo: join(home, "workspace") })).toMatchObject({
		live: false,
	});
	expect(await port.inspect({ sessionId: replacement.sessionId, repo: join(home, "workspace") })).toMatchObject({
		live: true,
	});
	expect(database!.inbox.turnRow(opRef)?.turn_state).toBe("accepted");
	expect(port.sends).toHaveLength(2);
	expect(
		logs.filter((line) => line.includes(`retired_hold originKey=${KEY}`) && line.includes("reason=stall")),
	).toHaveLength(1);
	port.complete(send.opRef, "must remain fenced");
	await manager!.tick(KEY);
	await eventually(
		() => database?.inbox.turnRow(opRef)?.turn_state === "done",
		"retired hold did not reconcile terminal",
	);
	const staleLogs = logs.filter((line) => line.startsWith(`stale_output originKey=${KEY}`));
	expect(staleLogs).toHaveLength(2);
	expect(staleLogs[0]).toContain("action=start");
	expect(staleLogs[1]).toMatch(/action=stop count=3 first=\S+ last=\S+ reason=stall/);
	expect(
		logs.filter((line) => line.startsWith("retired_session_host ") && line.includes(`session=${send.sessionId}`)),
	).toHaveLength(1);
	const retiredHostLogIndex = logs.findIndex(
		(line) => line.startsWith("retired_session_host ") && line.includes(`session=${send.sessionId}`),
	);
	const retiredHoldLogIndex = logs.findIndex(
		(line) => line.includes(`retired_hold originKey=${KEY}`) && line.includes("reason=stall"),
	);
	expect(retiredHostLogIndex).toBeLessThan(retiredHoldLogIndex);
	expect(logs.slice(retiredHoldLogIndex + 1).some((line) => line.includes(`session=${send.sessionId}`))).toBe(false);
	expect(terminal).toEqual(["replacement reply"]);
});

/** A torn initial send used to exercise recovery of persisted unaccepted turns. */
for (const restart of [false, true])
	for (const evidence of ["empty_live_queue", "dead_session", "transcript_only", "tail_disowned"] as const)
		test(`lost ACK retains exact operation (restart=${restart}, evidence=${evidence})`, async () => {
			class LostAckPort extends ScriptedSessionPort {
				unknown = true;
				tailDisownedStatus = false;
				override async attachTail(input: Parameters<ScriptedSessionPort["attachTail"]>[0]) {
					if (this.sends.length > 0 && this.unknown && evidence === "tail_disowned")
						throw new Error("session tail failed: session_unavailable");
					return await super.attachTail(input);
				}
				override async send(input: Parameters<ScriptedSessionPort["send"]>[0]) {
					const receipt = await super.send(input);
					if (this.sends.length === 1) throw new Error("ACK lost after native admission");
					return receipt;
				}
				override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
					if (this.unknown && evidence === "dead_session") throw endpointStale();
					const report = await super.status(input);
					return this.unknown && !this.tailDisownedStatus
						? { ...report, status: { status: "unknown" as const } }
						: report;
				}
				override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
					if (this.unknown && evidence === "dead_session") return { live: false, disowned: true };
					return await super.liveness(input);
				}
				async queueEmpty() {
					return true;
				}
			}
			const port = new LostAckPort({ onBind: (input) => `session-e${input.epoch}` });
			await harness(port);
			enqueue("lost-ack", "execute exactly once");
			await manager!.notifyInbound(KEY);
			const first = port.sends[0]!;
			if (evidence === "transcript_only") {
				port.appendAssistant(first.sessionId, "not an operation receipt");
				port.setActivity(first.sessionId, "idle");
			}
			if (restart) {
				await manager!.stop();
				database!.close();
				database = await Store.open(join(home, "gateway.db"));
				registerFixtureBindings(port);
				manager = new PersonaSessionManager({
					database,
					port,
					instanceId: "instance-test",
					repo: join(home, "workspace"),
				});
				port.tailDisownedStatus = evidence === "tail_disowned";
			}
			for (let sweep = 0; sweep < 3; sweep++) {
				if (restart) await manager!.recover();
				await manager!.tick(KEY);
			}
			expect(port.sends).toHaveLength(1);
			expect(port.binds).toHaveLength(1);
			expect(database!.inbox.turnRow(first.opRef)).toMatchObject({
				state: "pending",
				turn_state: restart && evidence === "tail_disowned" ? "accepted" : "bound",
				turn_op_ref: first.opRef,
				bound_session_id: first.sessionId,
				turn_epoch: 0,
			});
			expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: first.sessionId });
			// Same-operation native terminal proof still settles the original prompt.
			port.unknown = false;
			expect(
				(await port.status({ sessionId: first.sessionId, repo: join(home, "workspace"), opRef: first.opRef })).status
					.status,
			).toBe("in_flight");
			port.complete(first.opRef, "original result");
			await manager!.recover();
			await manager!.tick(KEY);
			await eventually(
				() => database!.inbox.turnRow(first.opRef)?.turn_state === "done",
				"original native terminal did not settle",
			);
			expect(port.sends).toHaveLength(1);
		});

class GhostSendPort extends ScriptedSessionPort {
	ghostOpRef: string | undefined;
	ghostSessionId: string | undefined;
	ghostDead = false;

	constructor() {
		super({ onBind: (input) => `session-e${input.epoch}` });
	}

	override async send(input: Parameters<ScriptedSessionPort["send"]>[0]) {
		if (this.ghostOpRef === undefined) {
			this.ghostOpRef = input.opRef;
			this.ghostSessionId = input.sessionId;
			this.sendAttempts.push(input);
			input.beforeWrite?.();
			throw new GjcCliError("gjc sdk session send reported failure", 0, "", {
				code: "timeout",
				message: "SDK session Router startup timed out.",
			});
		}
		return await super.send(input);
	}

	override async steer(input: Parameters<ScriptedSessionPort["steer"]>[0]) {
		if (input.sessionId === this.ghostSessionId)
			throw steerRefused("session is unavailable through the session Router");
		await super.steer(input);
	}

	override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
		if (input.opRef === this.ghostOpRef && this.ghostDead)
			throw Object.assign(new Error("session_unavailable"), { code: "session_unavailable" });
		return await super.status(input);
	}

	async liveness(input: { sessionId: string; repo: string }) {
		return { live: !(input.sessionId === this.ghostSessionId && this.ghostDead), disowned: false };
	}
}

class ModelNotSelectedPort extends ScriptedSessionPort {
	repaired = false;
	modelFailure: Error | undefined;

	constructor(options: ConstructorParameters<typeof ScriptedSessionPort>[0] = {}) {
		super({
			...options,
			onBind: options.onBind ?? ((input) => `session-e${input.epoch}`),
		});
	}

	override async send(input: Parameters<ScriptedSessionPort["send"]>[0]) {
		if (!this.repaired) {
			this.sendAttempts.push(input);
			throw new ModelNotSelectedError(input.opRef);
		}
		return await super.send(input);
	}

	override async setModel(input: Parameters<ScriptedSessionPort["setModel"]>[0]) {
		if (this.modelFailure) throw this.modelFailure;
		const receipt = await super.setModel(input);
		this.repaired = true;
		return receipt;
	}
}

class UnprovenModelNotSelectedPort extends ScriptedSessionPort {
	readonly error: Error;

	constructor(error: Error) {
		super({ onBind: (input) => `session-e${input.epoch}` });
		this.error = error;
	}

	override async send(input: Parameters<ScriptedSessionPort["send"]>[0]): Promise<never> {
		this.sendAttempts.push(input);
		input.beforeWrite?.();
		throw this.error;
	}
}

test("authenticated model_not_selected refusal requeues plain pending, notices once, and pauses hot-loop dispatch", async () => {
	const port = new ModelNotSelectedPort();
	const notices: PersonaFailureInput[] = [];
	const noticeStates: Array<string | null | undefined> = [];
	const logs: string[] = [];
	await harness(
		port,
		{
			modelRefusal: (input) => {
				notices.push(input);
				noticeStates.push(database!.inbox.pendingOldest(KEY)?.state);
			},
		},
		(line) => logs.push(line),
	);
	enqueue("model-not-selected", "keep this trigger pending");
	await manager!.notifyInbound(KEY);
	const refusedOpRef = latestOpRef;
	expect(database!.inbox.turnRow(refusedOpRef)).toBeUndefined();
	expect(database!.inbox.pendingOldest(KEY)).toMatchObject({
		message_id: "model-not-selected",
		state: "pending",
		turn_role: null,
		turn_state: null,
		turn_op_ref: null,
		bound_session_id: null,
		dispatched_at: null,
		terminal_delivery_id: null,
	});
	expect(freshTurnAttempt(database!, KEY, 0, "model-not-selected")).toBe(1);
	expect(port.sendAttempts).toHaveLength(1);
	expect(port.sends).toHaveLength(0);
	expect(manager!.state(KEY)).toBe("idle");
	expect(database!.inbox.nonterminalTurns(KEY)).toEqual([]);
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: "session-e0" });
	expect(notices).toHaveLength(1);
	expect(noticeStates).toEqual(["pending"]);
	expect(notices[0]?.error).toMatchObject({
		code: "model_not_selected",
		runtimeMessage: "request was not admitted because no model is selected",
	});
	expect(`${formatFailureNotice(notices[0]!.error)} Send /model <id> or /new`).toBe(
		"[turn failed] model_not_selected: request was not admitted because no model is selected Send /model <id> or /new",
	);

	enqueue("later-message", "wait behind the paused refusal");
	await manager!.notifyInbound(KEY);
	for (let sweep = 0; sweep < 3; sweep++) {
		await manager!.tick(KEY);
		await manager!.recover();
	}
	expect(port.sendAttempts).toHaveLength(1);
	expect(port.steers).toHaveLength(0);
	expect(database!.inbox.pendingOldest(KEY)?.message_id).toBe("model-not-selected");
	expect(database!.inbox.pendingCount(KEY)).toBe(2);
	expect(notices).toHaveLength(1);
	expect(
		logs.some((line) => line.includes(`opRef=${refusedOpRef}`) && line.includes("reason=model_not_selected")),
	).toBe(true);
	const blockedDispatches = logs.filter(
		(line) => line.includes("persona_dispatch_blocked") && line.includes("reason=model_not_selected"),
	);
	expect(blockedDispatches.length).toBeGreaterThan(0);
	expect(blockedDispatches.every((line) => line.includes("message=model-not-selected"))).toBe(true);
	expect(blockedDispatches[0]).toContain("message=model-not-selected");
	expect(blockedDispatches[0]).not.toContain("keep this trigger pending");
});

test("failed refusal-notice persistence propagates while the pause prevents retries", async () => {
	const port = new ModelNotSelectedPort();
	let noticeAttempts = 0;
	const released: string[] = [];
	const logs: string[] = [];
	await harness(
		port,
		{
			released: (opRef) => released.push(opRef),
			modelRefusal: () => {
				noticeAttempts++;
				expect(database!.inbox.pendingOldest(KEY)?.message_id).toBe("notice-persist-failure");
				throw new Error("notice persistence failed");
			},
		},
		(line) => logs.push(line),
	);
	enqueue("notice-persist-failure", "do not lose the refusal notice");
	await expect(manager!.notifyInbound(KEY)).rejects.toThrow("notice persistence failed");
	const refusedOpRef = latestOpRef;
	port.repaired = true;
	for (let sweep = 0; sweep < 3; sweep++) {
		await manager!.notifyInbound(KEY);
		await manager!.tick(KEY);
	}
	expect(database!.inbox.turnRow(refusedOpRef)).toBeUndefined();
	expect(database!.inbox.pendingOldest(KEY)?.message_id).toBe("notice-persist-failure");
	expect(manager!.state(KEY)).toBe("idle");
	expect(port.sendAttempts).toHaveLength(1);
	expect(port.sends).toHaveLength(0);
	expect(noticeAttempts).toBe(1);
	expect(released).toEqual([refusedOpRef]);
	expect(logs.some((line) => line.includes("notice persistence failed"))).toBe(true);
	expect(
		logs.filter((line) => line.includes("persona_dispatch_blocked") && line.includes("reason=model_not_selected")),
	).toHaveLength(3);
});

test("tail-close failure keeps the refusal pending and still persists its notice", async () => {
	const port = new ModelNotSelectedPort();
	const attach = port.attachTail.bind(port);
	let failCloseOnce = true;
	port.attachTail = async (input) => {
		const tail = await attach(input);
		const close = tail.close.bind(tail);
		tail.close = async () => {
			if (failCloseOnce) {
				failCloseOnce = false;
				throw new Error("tail close failed");
			}
			await close();
		};
		return tail;
	};
	const notices: PersonaFailureInput[] = [];
	const released: string[] = [];
	const logs: string[] = [];
	await harness(
		port,
		{
			released: (opRef) => released.push(opRef),
			modelRefusal: (input) => {
				notices.push(input);
				expect(database!.inbox.pendingOldest(KEY)?.message_id).toBe("tail-close-failure");
			},
		},
		(line) => logs.push(line),
	);
	enqueue("tail-close-failure", "keep the refusal trigger pending");
	await expect(manager!.notifyInbound(KEY)).rejects.toThrow("tail close failed");
	const refusedOpRef = latestOpRef;
	expect(database!.inbox.pendingOldest(KEY)).toMatchObject({ message_id: "tail-close-failure", state: "pending" });
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: "session-e0" });
	expect(manager!.state(KEY)).toBe("idle");
	expect(notices).toHaveLength(1);
	expect(released).toEqual([refusedOpRef]);
	expect(
		logs.some((line) => line.includes(`opRef=${refusedOpRef}`) && line.includes("reason=model_not_selected")),
	).toBe(true);
});

test("successful /model resumes the refused trigger on its existing session", async () => {
	const port = new ModelNotSelectedPort({
		onSend: (input, scripted) => scripted.complete(input.opRef, "fresh reply"),
	});
	const terminal: string[] = [];
	const notices: PersonaFailureInput[] = [];
	await harness(port, { terminal: (text) => terminal.push(text), modelRefusal: (input) => notices.push(input) });
	enqueue("refused-before-model", "replay after model selection");
	await manager!.notifyInbound(KEY);
	const refusedOpRef = latestOpRef;
	await manager!.runModelCommand(KEY, async (apply) => await apply("provider/model", () => {}));
	await eventually(() => terminal.length === 1, "successful model selection did not resume the pending trigger");
	expect(port.models).toContainEqual({
		sessionId: "session-e0",
		repo: join(home, "workspace"),
		selection: "provider/model",
	});
	expect(port.sendAttempts).toHaveLength(2);
	expect(port.sends).toHaveLength(1);
	expect(port.sends[0]).toMatchObject({ sessionId: "session-e0", text: "replay after model selection" });
	expect(port.sends[0]?.opRef).not.toBe(refusedOpRef);
	expect(terminal).toEqual(["fresh reply"]);
	expect(database!.inbox.turnRow(port.sends[0]!.opRef)).toMatchObject({ state: "done", turn_state: "done" });
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: "session-e0" });
	expect(notices).toHaveLength(1);
	expect(port.steers).toHaveLength(0);
});
// The refusal's retryInboundTurn already advanced the shared per-trigger
// retry ordinal that arms the one automatic submission-phase re-send, so the
// turn resumed by /model reports its own submission failure instead of
// spending a second send on the same trigger.
test("an accepted turn resumed after an authenticated refusal reports its submission failure without a re-send", async () => {
	const port = new ModelNotSelectedPort({
		onSend: (input, scripted) =>
			scripted.fail(input.opRef, "Prompt submission failed.", { code: "internal", outcome: REPEATABLE_SUBMISSION }),
	});
	const terminal: string[] = [];
	const failures: string[] = [];
	const notices: PersonaFailureInput[] = [];
	const logs: string[] = [];
	await harness(
		port,
		{
			terminal: (text) => terminal.push(text),
			failure: (message) => failures.push(message),
			modelRefusal: (input) => notices.push(input),
		},
		(line) => logs.push(line),
	);
	enqueue("refused-then-submission", "refusal spends the shared retry budget");
	await manager!.notifyInbound(KEY);
	const refusedOpRef = latestOpRef;
	expect(freshTurnAttempt(database!, KEY, 0, "refused-then-submission")).toBe(1);
	expect(port.sendAttempts).toHaveLength(1);
	expect(port.sends).toHaveLength(0);
	expect(notices).toHaveLength(1);

	await manager!.runModelCommand(KEY, async (apply) => await apply("provider/model", () => {}));
	await eventually(
		() => failures.length === 1 && manager!.state(KEY) === "idle",
		"resumed submission failure did not settle through the ordinary failure path",
	);

	expect(port.models).toContainEqual({
		sessionId: "session-e0",
		repo: join(home, "workspace"),
		selection: "provider/model",
	});
	expect(port.sendAttempts).toHaveLength(2);
	expect(port.sends).toHaveLength(1);
	const accepted = port.sends[0]!;
	expect(accepted.opRef).not.toBe(refusedOpRef);
	expect(accepted).toMatchObject({ sessionId: "session-e0", text: "refusal spends the shared retry budget" });
	expect(failures).toEqual(["internal: Prompt submission failed."]);
	expect(terminal).toEqual([]);
	expect(database!.inbox.turnRow(accepted.opRef)).toMatchObject({ state: "done", turn_state: "done" });
	expect(freshTurnAttempt(database!, KEY, 0, "refused-then-submission")).toBe(1);
	expect(database!.inbox.pendingCount(KEY)).toBe(0);
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: "session-e0" });
	expect(notices).toHaveLength(1);
	expect(
		logs.some(
			(line) =>
				line.startsWith("terminal_failure ") &&
				line.includes(`opRef=${accepted.opRef}`) &&
				line.includes("phase=submission"),
		),
	).toBe(true);
	expect(logs.filter((line) => line.startsWith("submission_retry "))).toHaveLength(0);
});

test("failed /model keeps the pending refusal paused", async () => {
	const port = new ModelNotSelectedPort();
	port.modelFailure = new Error("selection unavailable");
	const notices: PersonaFailureInput[] = [];
	await harness(port, { modelRefusal: (input) => notices.push(input) });
	enqueue("failed-model-selection", "must stay pending");
	await manager!.notifyInbound(KEY);
	const refusedOpRef = latestOpRef;
	await expect(manager!.runModelCommand(KEY, async (apply) => await apply("provider/model", () => {}))).rejects.toThrow(
		"selection unavailable",
	);
	port.modelFailure = undefined;
	port.repaired = true;
	enqueue("after-failed-model", "also waits");
	await manager!.notifyInbound(KEY);
	for (let sweep = 0; sweep < 3; sweep++) await manager!.tick(KEY);
	expect(database!.inbox.pendingOldest(KEY)?.message_id).toBe("failed-model-selection");
	expect(database!.inbox.turnRow(refusedOpRef)).toBeUndefined();
	expect(port.models).toEqual([]);
	expect(port.sendAttempts).toHaveLength(1);
	expect(port.sends).toHaveLength(0);
	expect(port.steers).toHaveLength(0);
	expect(notices).toHaveLength(1);
});

test("process restart clears the in-memory refusal pause and retries the pending message", async () => {
	const port = new ModelNotSelectedPort({
		onSend: (input, scripted) => scripted.complete(input.opRef, "only reply"),
	});
	const terminal: string[] = [];
	const notices: PersonaFailureInput[] = [];
	await harness(port, { terminal: (text) => terminal.push(text), modelRefusal: (input) => notices.push(input) });
	enqueue("restart-model-refusal", "retry after restart");
	await manager!.notifyInbound(KEY);
	const rejectedOpRef = latestOpRef;
	expect(database!.inbox.pendingOldest(KEY)?.message_id).toBe("restart-model-refusal");
	await manager!.stop();
	manager = undefined;
	port.repaired = true;
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onTerminal: ({ text }) => {
				terminal.push(text);
			},
		}),
	});
	await manager.recover();
	await eventually(() => terminal.length === 1, "released trigger did not deliver");
	expect(port.sendAttempts).toHaveLength(2);
	expect(port.sends).toHaveLength(1);
	expect(port.sends[0]!.opRef).not.toBe(rejectedOpRef);
	expect(port.sends[0]).toMatchObject({ sessionId: "session-e0", text: "retry after restart" });
	expect(terminal).toEqual(["only reply"]);
	expect(database.inbox.pendingCount(KEY)).toBe(0);
	expect(database.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: "session-e0" });
	expect(notices).toHaveLength(1);
});

test("/new discards the paused trigger and admits fresh input in the next epoch", async () => {
	const port = new ModelNotSelectedPort({
		onSend: (input, scripted) => scripted.complete(input.opRef, "new session reply"),
	});
	const terminal: string[] = [];
	await harness(port, { terminal: (text) => terminal.push(text) });
	enqueue("discard-refused", "discard this refused prompt");
	await manager!.notifyInbound(KEY);
	const refusedOpRef = latestOpRef;
	await manager!.reset(KEY, JSON.stringify(ORIGIN), new Date(Date.now() + 1_000).toISOString());
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
	expect(database!.inbox.turnRow(refusedOpRef)).toBeUndefined();
	expect(database!.inbox.pendingOldest(KEY)).toBeUndefined();
	port.repaired = true;
	enqueue("fresh-after-new", "fresh traffic after /new");
	await manager!.notifyInbound(KEY);
	await eventually(() => terminal.length === 1, "fresh post-/new traffic did not dispatch");
	expect(port.sendAttempts).toHaveLength(2);
	expect(port.sends).toHaveLength(1);
	expect(port.sends[0]).toMatchObject({ sessionId: "session-e1", text: "fresh traffic after /new" });
	expect(port.sends[0]?.opRef).not.toBe(refusedOpRef);
	expect(terminal).toEqual(["new session reply"]);
	expect(database!.inbox.pendingCount(KEY)).toBe(0);
});

for (const fixture of [
	{
		name: "transport failure with the exact code",
		error: new GjcCliError("relay disconnected before the prompt reply", 0, "", { code: "model_not_selected" }),
	},
	{ name: "diagnostic text only", error: new GjcCliError("failed", 0, "", { message: "model_not_selected" }) },
	{
		name: "nested code",
		error: new GjcCliError("failed", 0, "", { detail: { code: "model_not_selected" } }),
	},
	{ name: "malformed code", error: new GjcCliError("failed", 0, "", { code: 42 }) },
	{ name: "plain error text", error: new Error("model_not_selected") },
	{ name: "refusal for a different op-ref", error: new ModelNotSelectedError("different-op-ref") },
] as const)
	test(`${fixture.name} is not retried as an authenticated model refusal`, async () => {
		const port = new UnprovenModelNotSelectedPort(fixture.error);
		const notices: PersonaFailureInput[] = [];
		const logs: string[] = [];
		await harness(port, { modelRefusal: (input) => notices.push(input) }, (line) => logs.push(line));
		enqueue("unproven-model-refusal", "never duplicate uncertain input");
		await manager!.notifyInbound(KEY);
		const opRef = latestOpRef;
		await manager!.tick(KEY);
		await manager!.recover();
		expect(database!.inbox.turnRow(opRef)).toMatchObject({ state: "pending", turn_state: "bound" });
		expect(manager!.state(KEY)).toBe("turn-running");
		expect(port.sendAttempts).toHaveLength(1);
		expect(port.sends).toHaveLength(0);
		expect(notices).toHaveLength(0);
		expect(logs.some((line) => line.includes(`persona_send_ambiguous origin=${KEY} opRef=${opRef}`))).toBe(true);
	});

test("a transport without live steering queues follow-ups for the next turn without a steer attempt or error", async () => {
	class NoLiveSteerPort extends ScriptedSessionPort {
		readonly supportsLiveSteer = false;
		steerAttempts = 0;

		override async steer(): Promise<void> {
			this.steerAttempts++;
			throw steerRefused("agy live steering is unavailable for this turn");
		}
	}

	const port = new NoLiveSteerPort();
	const logs: Array<{ readonly line: string; readonly level?: string }> = [];
	await harness(port, {}, (line, level) => logs.push({ line, level }));
	enqueue("m-1", "first");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	enqueue("m-2", "queued follow-up");
	await manager!.notifyInbound(KEY);
	for (let tick = 0; tick < 3; tick++) await manager!.tick(KEY);
	expect(port.steerAttempts).toBe(0);
	expect(port.steers).toHaveLength(0);
	expect(logs.some((entry) => entry.line.startsWith("steer_failed "))).toBe(false);
	expect(logs.some((entry) => entry.line.startsWith("steer_ambiguous "))).toBe(false);
	expect(port.sends).toHaveLength(1);
	expect(database!.inbox.pendingOldest(KEY)?.message_id).toBe("m-2");
	port.complete(first.opRef, "first answer");
	await eventually(() => port.sends.length === 2, "queued follow-up did not dispatch after terminal");
	expect(port.sends[1]).toMatchObject({ sessionId: first.sessionId, text: "queued follow-up" });
	port.complete(port.sends[1]!.opRef, "second answer");
	await eventually(() => database!.inbox.pendingCount(KEY) === 0, "queued follow-up was lost or left pending");
});

test("a refused running steer waits without rotating or retrying, then sends on the same session", async () => {
	const port = new ScriptedSessionPort({
		onSteer: () => {
			throw steerRefused();
		},
	});
	await harness(port);
	enqueue("m-1", "first");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	enqueue("m-2", "next turn");
	await manager!.notifyInbound(KEY);
	for (let tick = 0; tick < 3; tick++) await manager!.tick(KEY);
	expect(port.steers).toHaveLength(1);
	expect(port.binds).toHaveLength(1);
	expect(port.sends).toHaveLength(1);
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(database!.inbox.pendingOldest(KEY)?.message_id).toBe("m-2");
	port.complete(first.opRef, "first answer");
	await eventually(() => port.sends.length === 2, "pending message did not dispatch after terminal");
	expect(port.sends[1]).toMatchObject({ sessionId: first.sessionId, text: "next turn" });
	expect(port.binds).toHaveLength(1);
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	port.complete(port.sends[1]!.opRef, "second answer");
	await eventually(() => database!.inbox.pendingCount(KEY) === 0, "input was lost or left pending");
});

for (const details of [{ code: "receipt_identity_mismatch" }, { code: "unknown_receipt", refused: true }])
	test(`ambiguous ${details.code} stays attributed across restart and terminal without a new operation`, async () => {
		let accepted = false;
		const port = new ScriptedSessionPort({
			onSteer: () => {
				if (!accepted) throw new GjcCliError("uncertain receipt", 0, "", details);
			},
		});
		await harness(port);
		enqueue("m-1", "first");
		await manager!.notifyInbound(KEY);
		const first = port.sends[0]!;
		enqueue("m-2", "held input");
		await manager!.notifyInbound(KEY);
		const clientRef = port.steers[0]!.clientRef;
		expect(database!.inbox.steersHeld(first.opRef).map((row) => row.message_id)).toEqual(["m-2"]);
		await manager!.stop();
		manager = new PersonaSessionManager({
			database: database!,
			port,
			instanceId: "instance-test",
			repo: join(home, "workspace"),
			onTurnStart: ({ trigger }) => ({ text: trigger.body }),
		});
		await manager.recover();
		await manager.tick(KEY);
		port.complete(first.opRef, "first answer");
		await manager.tick(KEY);
		await eventually(() => database!.inbox.turnRow(first.opRef)?.turn_state === "done", "terminal not recovered");
		await manager.tick(KEY);
		expect(database!.inbox.steersHeld(first.opRef).map((row) => row.message_id)).toEqual(["m-2"]);
		expect(database!.inbox.pendingOldest(KEY)).toBeUndefined();
		expect(port.sends).toHaveLength(1);
		expect(port.binds).toHaveLength(1);
		expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
		expect(new Set(port.steers.map((steer) => steer.clientRef))).toEqual(new Set([clientRef]));
		accepted = true;
		await manager.tick(KEY);
		expect(database!.inbox.turnRows(first.opRef).find((row) => row.message_id === "m-2")).toMatchObject({
			turn_state: "done",
			turn_role: "steer",
		});
		expect(port.sends).toHaveLength(1);
	});

/**
 * Live 2026-09-05 (every main cutover from a schema-16 home): a BOUND trigger
 * on disk pointed at a session the new broker has never heard of. Status came
 * back adoptable, and the tail attach then threw
 * `session tail failed: session_unavailable`, which crashed the actor's recovery
 * and wedged the origin ("already has a nonterminal turn") until the row was
 * hand-edited.
 */
test("startup recovery preserves a bound operation whose running status is known but tail attach is disowned", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("m-1", "orphaned by cutover");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "turn did not start");
	const orphan = port.sends[0]!;
	const opRef = latestOpRef;
	await manager?.stop();
	// The row as the old runtime left it: bound, never acknowledged.
	database?.transaction((tx) => database && retryInboundTurn(database, tx, opRef));
	database?.transaction((tx) =>
		database?.inbox.bindTurn(tx, { messageId: "m-1", originKey: KEY, epoch: 0, opRef, sessionId: orphan.sessionId }),
	);
	database!.transaction((tx) => database!.inbox.markSendAttempted(tx, opRef));
	expect(database?.inbox.turnRow(opRef)).toMatchObject({ turn_state: "bound" });

	const logs: string[] = [];
	class DisowningTailPort extends ScriptedSessionPort {
		override async attachTail(input: Parameters<ScriptedSessionPort["attachTail"]>[0]) {
			if (input.sessionId === orphan.sessionId) throw new Error("session tail failed: session_unavailable");
			return await super.attachTail(input);
		}
	}
	const disowning = new DisowningTailPort({ onBind: (input) => `fresh-e${input.epoch}` });
	registerFixtureBindings(disowning);
	disowning.seedOperation(opRef, orphan.sessionId, "in_flight");
	// inspect/status still describe the session as live and the op as running
	// (live shape: the id is indexed but the tail router disowns it).
	disowning.setSessionState(orphan.sessionId, { repo: join(home, "workspace"), live: true, deleted: false });
	manager = new PersonaSessionManager({
		database: database!,
		port: disowning,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		log: (line) => logs.push(line),
		onTurnStart: ({ trigger }) => ({ text: trigger.body }),
	});
	await manager.recover();
	expect(logs.some((line) => line.startsWith("recovery_turn_failed") && line.includes(opRef))).toBe(true);
	expect(disowning.sends).toHaveLength(0);
	expect(database!.inbox.turnRow(opRef)).toMatchObject({
		state: "pending",
		turn_state: "accepted",
		turn_op_ref: opRef,
		bound_session_id: orphan.sessionId,
		turn_epoch: 0,
	});
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	// Native status/result recovery does not require an unavailable tail.
	disowning.seedOperation(opRef, orphan.sessionId, "terminal_ok", "original operation result");
	await manager.recover();
	expect(database!.inbox.turnRow(opRef)?.turn_state).toBe("done");
	expect(disowning.sends).toHaveLength(0);
});

test("startup recovery preserves a retired ambiguous bound turn after the broker disowns its session", async () => {
	const port = new GhostSendPort();
	await harness(port);
	enqueue("m-1", "torn send");
	await manager?.notifyInbound(KEY);
	const ghostOpRef = port.ghostOpRef!;
	// Only an explicit operator reset retires this still-unresolved turn.
	await manager?.reset(KEY, JSON.stringify(ORIGIN));
	enqueue("m-2", "replacement turn");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "replacement turn did not start");
	const replacement = port.sends[0]!;
	port.complete(replacement.opRef, "answered");
	await eventually(
		() => database?.inbox.turnRow(replacement.opRef)?.turn_state === "done",
		"replacement did not close",
	);
	// Exactly the live shape: epoch rotated, ghost trigger still bound on a dead session.
	expect(database?.inbox.turnRow(ghostOpRef)).toMatchObject({ state: "pending", turn_state: "bound", turn_epoch: 0 });
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
	await manager?.stop();

	port.ghostDead = true;
	const logs: string[] = [];
	const released: string[] = [];
	manager = new PersonaSessionManager({
		database: database!,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		log: (line) => logs.push(line),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onReleased: ({ turn }) => {
				released.push(turn.opRef);
			},
		}),
	});
	await manager.recover();
	expect(
		logs.some((line) => line.includes(`opRef=${ghostOpRef}`) && line.includes("reason=operation_state_unknown")),
	).toBe(true);
	expect(released).toEqual([]);
	expect(port.sends).toHaveLength(1);
	expect(database!.inbox.turnRow(ghostOpRef)).toMatchObject({
		state: "pending",
		turn_state: "bound",
		turn_op_ref: ghostOpRef,
		bound_session_id: port.ghostSessionId,
		turn_epoch: 0,
	});
	expect(database?.bindings.getSessionRecord(KEY)?.epoch).toBe(1);
});

test("a tail attach that fails before any send releases the lifecycle it created", async () => {
	class HelloLostOncePort extends ScriptedSessionPort {
		failures = 0;
		override async attachTail(input: TailAttachInput) {
			if (this.failures === 0) {
				this.failures += 1;
				throw new Error("host hello did not arrive");
			}
			return await super.attachTail(input);
		}
	}
	const port = new HelloLostOncePort();
	const released: string[] = [];
	await harness(port, { released: (opRef) => released.push(opRef) });
	enqueue("hello-lost", "reply after the relay recovers");
	await manager?.notifyInbound(KEY).catch(() => undefined);

	expect(port.failures).toBe(1);
	expect(port.sends).toEqual([]);
	expect(released).toEqual([latestOpRef]);
	// Nothing was sent (#675): the trigger is plain pending again, not stranded bound.
	expect(database?.inbox.turnRow(latestOpRef)).toBeUndefined();
	expect(database?.inbox.pendingOldest(KEY)).toMatchObject({ message_id: "hello-lost", turn_state: null });
});

/**
 * 가8: a gjc session host closes itself after 30 idle minutes. The broker keeps
 * the saved session (live=false, deleted=false; canonical normalization consumes
 * `locator.cwd`). This test double returns undefined for closed-host inspect.
 * `staleLive` models a
 * broker that still reports the closed host live, so the send reaches the dead
 * host and fails with `host hello did not arrive`.
 */
class IdleClosedHostPort extends ScriptedSessionPort {
	closed = new Set<string>();
	staleLive = false;
	deleted = false;
	resumeCalls = 0;

	override async inspect(input: { sessionId: string; repo: string }) {
		if (this.closed.has(input.sessionId)) {
			this.inspections.push(input);
			return undefined;
		}
		return await super.inspect(input);
	}

	override async liveness(input: { sessionId: string; repo: string }) {
		if (!this.closed.has(input.sessionId)) return await super.liveness(input);
		return {
			live: this.staleLive,
			disowned: false,
			workspace: input.repo,
			...(this.deleted ? { deleted: true } : {}),
		};
	}

	override async attachTail(input: TailAttachInput) {
		if (this.closed.has(input.sessionId)) throw new Error("host hello did not arrive");
		return await super.attachTail(input);
	}

	override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
		if (this.closed.has(input.sessionId))
			throw Object.assign(new Error("session_unavailable"), { code: "session_unavailable" });
		return await super.status(input);
	}

	override async resume(input: { sessionId: string; repo: string; originKey: string; epoch: number }) {
		this.resumeCalls += 1;
		const binding = await super.resume(input);
		this.closed.delete(input.sessionId);
		return binding;
	}
}

/** A closed host the broker has also dropped from its index (disowned). */
class ForgottenSessionPort extends IdleClosedHostPort {
	forgotten = false;
	override async liveness(input: { sessionId: string; repo: string }) {
		if (this.forgotten && this.closed.has(input.sessionId)) return { live: undefined, disowned: true };
		return await super.liveness(input);
	}
	override async ensureSessionPrincipal(input: Parameters<ScriptedSessionPort["ensureSessionPrincipal"]>[0]) {
		await super.ensureSessionPrincipal(input);
		if (this.forgotten && this.closed.has(input.sessionId))
			throw new Error(`cannot refresh session ${input.sessionId}: saved authority is unavailable`);
	}
}

async function idleClosedHarness() {
	const port = new IdleClosedHostPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	const terminal: string[] = [];
	await harness(port, { terminal: (text) => terminal.push(text) }, (line) => logs.push(line));
	enqueue("before-idle", "earlier conversation");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "first turn did not start");
	const first = port.sends[0]!;
	port.complete(first.opRef, "earlier answer");
	await eventually(() => terminal.length === 1, "first turn did not finish");
	// Thirty idle minutes later the host is gone.
	port.closed.add(first.sessionId);
	for (const tail of port.tailsOf(first.sessionId)) await tail.close();
	return { port, logs, terminal, sessionId: first.sessionId };
}

test("가8: the first message after the host closed itself resumes the same session before sending", async () => {
	const { port, logs, terminal, sessionId } = await idleClosedHarness();
	enqueue("after-idle", "결론?");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 2, "message after idle was not sent");
	expect(port.resumeCalls).toBe(1);
	expect(port.sends[1]).toMatchObject({ sessionId, text: "결론?" });
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(logs.some((line) => line.startsWith("session_resumed") && line.includes(`session=${sessionId}`))).toBe(true);
	port.complete(port.sends[1]!.opRef, "이어서 답");
	await eventually(() => terminal.length === 2, "resumed turn did not deliver");
	expect(terminal).toEqual(["earlier answer", "이어서 답"]);
});

test("가8: an attach failure after a closed host requeues the trigger without resending or resuming", async () => {
	const { port, logs, terminal, sessionId } = await idleClosedHarness();
	port.staleLive = true;
	enqueue("after-idle", "작업다됨?");
	await manager!.notifyInbound(KEY).catch(() => undefined);
	expect(port.sends).toHaveLength(1);
	const opRef = latestOpRef;
	expect(database!.inbox.turnRow(opRef)).toBeUndefined();

	await manager!.recover();
	await manager!.tick(KEY);
	expect(port.sends).toHaveLength(1);
	expect(port.resumeCalls).toBe(0);
	// No prompt was sent (#675): the trigger is back to plain pending, never bound forever.
	expect(database!.inbox.turnRow(opRef)).toBeUndefined();
	expect(database!.inbox.pendingOldest(KEY)).toMatchObject({ message_id: "after-idle", turn_state: null });
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	expect(logs.some((line) => line.startsWith("recovery_requeue_unaccepted"))).toBe(false);
	expect(terminal).toEqual(["earlier answer"]);
	expect(database!.inbox.pendingCount(KEY)).toBe(1);
});

test("가8: a failed resume cannot authorize a resend or a resume", async () => {
	const { port, logs, sessionId } = await idleClosedHarness();
	port.staleLive = true;
	port.failResume(sessionId);
	enqueue("after-idle", "결론");
	await manager!.notifyInbound(KEY).catch(() => undefined);
	const opRef = latestOpRef;
	await manager!.recover();
	await manager!.tick(KEY);
	expect(port.sends).toHaveLength(1);
	expect(port.resumeCalls).toBe(0);
	expect(logs.some((line) => line.startsWith("recovery_requeue_unaccepted"))).toBe(false);
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	// No prompt was sent (#675): the trigger is back to plain pending, never bound forever.
	expect(database!.inbox.turnRow(opRef)).toBeUndefined();
	expect(database!.inbox.pendingOldest(KEY)).toMatchObject({ message_id: "after-idle", turn_state: null });
});

test("가8: a deleted saved session is never resumed", async () => {
	const { port, sessionId } = await idleClosedHarness();
	port.staleLive = true;
	port.deleted = true;
	enqueue("after-idle", "로컬에놔둬");
	await manager!.notifyInbound(KEY).catch(() => undefined);
	const opRef = latestOpRef;
	await manager!.recover();
	await manager!.tick(KEY);
	expect(port.sends).toHaveLength(1);
	expect(port.resumeCalls).toBe(0);
	expect(database!.bindings.getSessionRecord(KEY)?.epoch).toBe(0);
	// No prompt was sent (#675): the trigger is back to plain pending, never bound forever.
	expect(database!.inbox.turnRow(opRef)).toBeUndefined();
	expect(database!.inbox.pendingOldest(KEY)).toMatchObject({ message_id: "after-idle", turn_state: null });
});

test("a stored session the broker no longer indexes is replaced instead of refusing every message", async () => {
	const port = new ForgottenSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const terminal: string[] = [];
	await harness(port, { terminal: (text) => terminal.push(text) });
	enqueue("before-idle", "earlier conversation");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "first turn did not start");
	const first = port.sends[0]!;
	port.complete(first.opRef, "earlier answer");
	await eventually(() => terminal.length === 1, "first turn did not finish");
	port.closed.add(first.sessionId);
	port.forgotten = true;
	for (const tail of port.tailsOf(first.sessionId)) await tail.close();
	// BrokerSessionPort.bind rotates the epoch when the broker disowns the stored session.
	const bind = port.bind;
	port.bind = async (input) => {
		const epoch = database!.transaction((tx) => database!.bindings.rotateEpoch(tx, input.originKey));
		return await bind({ ...input, epoch });
	};

	enqueue("weeks-later", "아직 있어?");
	await manager!.notifyInbound(KEY).catch(() => undefined);
	await eventually(() => port.sends.length === 2, "message to a forgotten session was not sent");
	const replacement = port.sends[1]!;
	expect(replacement).toMatchObject({ sessionId: "session-e1", text: "아직 있어?" });
	expect(port.resumeCalls).toBe(0);
	const effectiveEpoch = database!.bindings.getSessionRecord(KEY)?.epoch;
	expect(effectiveEpoch).toBe(1);
	expect(database!.inbox.turnRow(replacement.opRef)).toMatchObject({
		turn_epoch: effectiveEpoch,
		bound_session_id: replacement.sessionId,
	});
	port.complete(replacement.opRef, "네");
	await eventually(() => terminal.length === 2, "replacement turn did not deliver");
});

test("a disowned-session replacement persists the rotated epoch and survives restart recovery", async () => {
	const port = new ForgottenSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const terminal: string[] = [];
	await harness(port, { terminal: (text) => terminal.push(text) });
	enqueue("before-idle", "earlier conversation");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "first turn did not start");
	const first = port.sends[0]!;
	port.complete(first.opRef, "earlier answer");
	await eventually(() => terminal.length === 1, "first turn did not finish");
	port.closed.add(first.sessionId);
	port.forgotten = true;
	for (const tail of port.tailsOf(first.sessionId)) await tail.close();
	// BrokerSessionPort.bind rotates the epoch when the broker disowns the stored session.
	const bind = port.bind;
	port.bind = async (input) => {
		const epoch = database!.transaction((tx) => database!.bindings.rotateEpoch(tx, input.originKey));
		return await bind({ ...input, epoch });
	};

	enqueue("weeks-later", "아직 있어?");
	await manager!.notifyInbound(KEY).catch(() => undefined);
	await eventually(() => port.sends.length === 2, "message to a forgotten session was not sent");
	const replacement = port.sends[1]!;
	const replacementEpoch = database!.bindings.getSessionRecord(KEY)?.epoch;
	expect(replacement).toMatchObject({ sessionId: "session-e1", text: "아직 있어?" });
	expect(replacementEpoch).toBe(1);
	await eventually(
		() => database!.inbox.turnRow(replacement.opRef)?.turn_state === "accepted",
		"replacement turn was not accepted before restart",
	);
	expect(database!.inbox.turnRow(replacement.opRef)).toMatchObject({
		turn_epoch: replacementEpoch,
		bound_session_id: replacement.sessionId,
	});
	await manager!.stop();

	const recoveredTerminal: string[] = [];
	manager = new PersonaSessionManager({
		database: database!,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onTerminal: ({ text }) => {
				recoveredTerminal.push(text);
			},
		}),
	});
	await manager.recover();
	port.complete(replacement.opRef, "재시작 후에도 답한다");
	await manager.tick(KEY);
	await eventually(
		() => recoveredTerminal.length === 1,
		"recovered replacement turn did not deliver its terminal answer",
	);
	expect(recoveredTerminal).toEqual(["재시작 후에도 답한다"]);
	expect(database!.inbox.turnRow(replacement.opRef)).toMatchObject({ state: "done", turn_state: "done" });
});

test("가8: a deleted closed binding is not resumed before the send either", async () => {
	const { port } = await idleClosedHarness();
	port.deleted = true;
	enqueue("after-idle", "다음");
	await manager!.notifyInbound(KEY).catch(() => undefined);
	expect(port.resumeCalls).toBe(0);
});

test("startup recovery reconstructs an accepted durable turn and reconciles status plus turn.result", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("m-1", "recover me");
	await manager?.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "accepted turn did not start before restart");
	const oldManager = manager!;
	const opRef = port.sends[0]!.opRef;
	await oldManager.stop();
	const terminal: string[] = [];
	manager = new PersonaSessionManager({
		database: database!,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
			onTerminal: ({ text }) => {
				terminal.push(text);
			},
		}),
	});
	await manager.recover();
	port.complete(opRef, "recovered reply");
	await manager.tick(KEY);
	await eventually(() => terminal.length === 1, "recovered actor did not deliver terminal output");
	expect(terminal).toEqual(["recovered reply"]);
	expect(port.workerOutputReads.some((input) => input.opRef === opRef)).toBe(true);
	expect(database?.inbox.turnRow(opRef)).toMatchObject({ state: "done", turn_state: "done" });
});

test("turn op-refs are SDK-safe even when platform ids contain unsafe bytes", async () => {
	const opRef = personaTurnOpRef("instance", "discord/channel/room", 4, "message id / with spaces");
	expect(opRef).toMatch(/^gw-p-[0-9a-f]{32}$/);
});

test("notifyInbound immediately starts a turn while idle", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("m-1", "live policy");
	await manager?.notifyInbound(KEY);

	expect(manager?.state(KEY)).toBe("turn-running");
	expect(port.sends).toEqual([expect.objectContaining({ text: "live policy", opRef: latestOpRef })]);
});

test("a replacement relay handle is probed at its own epoch 1 after the previous handle closed (#969)", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("relay-replaced", "keep working");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "live turn did not start");
	const opRef = latestOpRef;
	const status = port.status.bind(port);
	const probed = new Set<unknown>();
	port.status = async (input) => {
		if (input.opRef !== opRef) return await status(input);
		if (input.relay) {
			probed.add(input.relay);
			throw new RelayClosedError(input.sessionId, "relay unavailable", false);
		}
		return await status(input);
	};
	await manager!.reconcile(KEY);
	expect(probed.size).toBe(1);

	// Fencing closes the failed handle; the replacement starts a fresh connection at
	// epoch 1, which must not inherit the closed handle's skip.
	await manager!.onBrokerGeneration(1);
	expect(probed.size).toBe(2);
});

test("lane_report steer uses lane framing, not user framing", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("human-trigger", "first");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "initial persona turn did not start");
	enqueue("lane-report-steer", "[lane child] completed: result", "lane_report");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.steers.length === 1, "lane report was not steered into the running turn");
	expect(port.steers[0]?.text).toBe(
		"[Internal report that arrived while you were working. Absorb it; mention it to the conversation only if useful.]\n\n[lane child] completed: result\n\nConversation language: English (en). Write every reply to this conversation in English, including replies to internal reports and monitor results.",
	);
	expect(port.steers[0]?.text).not.toContain("Additional message from the user");
	expect(database!.inbox.turnRows(latestOpRef)).toEqual(
		expect.arrayContaining([
			expect.objectContaining({ message_id: "lane-report-steer", source: "lane_report", turn_role: "steer" }),
		]),
	);
});

test("/new keeps pending lane_report rows while discarding platform rows", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("platform-before-new", "old human", "platform");
	enqueue("internal-before-new", "[lane child] attempt_ended", "lane_report");
	await manager!.reset(KEY, JSON.stringify(ORIGIN), "2030-09-01T00:00:00.000Z");
	await eventually(() => port.sends.length === 1, "pending lane report was not admitted after /new");
	expect(database!.inbox.turnRow(latestOpRef)).toMatchObject({
		message_id: "internal-before-new",
		source: "lane_report",
		state: "pending",
	});
	expect(port.sends[0]?.text).toBe("[lane child] attempt_ended");
});

test("admissionHold reports a quarantined nonterminal persona turn", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	enqueue("quarantined-trigger", "original request");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "persona turn did not start");
	const authority = database!.inspectBrokerAuthority().authority;
	if (!authority) throw new Error("fixture broker authority missing");
	database!.transaction((tx) =>
		database!.bindings.cutoverBrokerAuthority(tx, {
			expectedAuthority: authority,
			targetAuthority: { canonicalAgentDir: join(home, "next-agent"), identity: "next-owner" },
			evidence: "test quarantine for admission hold",
			disposition: "quarantine",
		}),
	);
	expect(manager!.admissionHold(KEY)).toBe("quarantined_turn");
});
test("two messages 50ms apart start one turn and steer the second", async () => {
	const port = new ScriptedSessionPort();
	await harness(port);
	const now = Date.now();
	expect(
		database?.transaction((tx) =>
			database?.inbox.enqueue(tx, {
				messageId: "m-1",
				originKey: KEY,
				originRefJson: JSON.stringify(ORIGIN),
				body: "first fragment",
				receivedAt: new Date(now).toISOString(),
			}),
		),
	).toBe(true);
	expect(
		database?.transaction((tx) =>
			database?.inbox.enqueue(tx, {
				messageId: "m-2",
				originKey: KEY,
				originRefJson: JSON.stringify(ORIGIN),
				body: "second fragment",
				receivedAt: new Date(now + 50).toISOString(),
			}),
		),
	).toBe(true);

	await manager?.notifyInbound(KEY);

	expect(manager?.state(KEY)).toBe("turn-running");
	expect(port.sends).toEqual([expect.objectContaining({ text: "first fragment", opRef: latestOpRef })]);
	expect(port.steers).toEqual([
		expect.objectContaining({
			sessionId: port.sends[0]!.sessionId,
			text: expect.stringMatching(/^\[Additional message[^\n]*\]\nsecond fragment$/),
		}),
	]);
	expect(database?.inbox.turnRows(latestOpRef)).toEqual([
		expect.objectContaining({
			message_id: "m-1",
			state: "pending",
			turn_role: "trigger",
			turn_state: "accepted",
		}),
		expect.objectContaining({
			message_id: "m-2",
			state: "done",
			turn_role: "steer",
			turn_state: "done",
			turn_op_ref: latestOpRef,
		}),
	]);

	port.complete(latestOpRef, "done");
	await eventually(
		() =>
			database?.inbox.turnRows(latestOpRef).every((row) => row.state === "done" && row.turn_state === "done") === true,
		"turn rows did not complete after terminal tail evidence",
	);
});

test("a pending message already rendered into the turn's unread context is closed, not steered twice", async () => {
	// Live 2026-09-27: rows requeued by recovery were both listed as unread in the
	// next turn's prompt AND steered into that turn, so every message was answered twice.
	const port = new ScriptedSessionPort();
	const lines: string[] = [];
	await harness(port, { contextMessageIds: ["m-1", "m-2", "m-3"] }, (line) => lines.push(line));
	const now = Date.now();
	for (const [index, id] of ["m-1", "m-2", "m-3", "m-4"].entries())
		expect(
			database?.transaction((tx) =>
				database?.inbox.enqueue(tx, {
					messageId: id,
					originKey: KEY,
					originRefJson: JSON.stringify(ORIGIN),
					body: `body ${id}`,
					receivedAt: new Date(now + index * 10).toISOString(),
				}),
			),
		).toBe(true);

	await manager?.notifyInbound(KEY);

	expect(manager?.state(KEY)).toBe("turn-running");
	expect(port.sends).toEqual([expect.objectContaining({ text: "body m-1", opRef: latestOpRef })]);
	// Only the message that was NOT in the prompt's unread context is steered.
	expect(port.steers).toEqual([expect.objectContaining({ text: expect.stringMatching(/\nbody m-4$/) })]);
	expect(database?.inbox.pendingOldest(KEY)).toBeUndefined();
	for (const id of ["m-2", "m-3"])
		expect(database?.inbox.turnRows(latestOpRef).find((row) => row.message_id === id)).toMatchObject({
			state: "done",
			turn_role: "steer",
			turn_state: "done",
		});
	expect(lines.filter((line) => line.startsWith("steer_skip "))).toHaveLength(2);

	// A later tick must not re-offer the closed rows.
	await manager?.notifyInbound(KEY);
	expect(port.steers).toHaveLength(1);
	port.complete(latestOpRef, "done");
});

test("PR #337: an edit row for a message in unread context IS still steered despite the original being in context", async () => {
	// Regression: edits carry new text and must be steered even when the original message is in the prompt.
	const port = new ScriptedSessionPort();
	const lines: string[] = [];
	await harness(port, { contextMessageIds: ["original-msg"] }, (line) => lines.push(line));
	const now = Date.now();
	expect(
		database?.transaction((tx) =>
			database?.inbox.enqueue(tx, {
				messageId: "trigger-msg",
				originKey: KEY,
				originRefJson: JSON.stringify(ORIGIN),
				body: "Start working",
				receivedAt: new Date(now).toISOString(),
			}),
		),
	).toBe(true);
	expect(
		database?.transaction((tx) =>
			database?.inbox.enqueue(tx, {
				messageId: "edit-msg",
				originKey: KEY,
				originRefJson: JSON.stringify(ORIGIN),
				body: "Actually, do this instead",
				receivedAt: new Date(now + 50).toISOString(),
			}),
		),
	).toBe(true);

	await manager?.notifyInbound(KEY);

	expect(manager?.state(KEY)).toBe("turn-running");
	expect(port.sends).toEqual([expect.objectContaining({ text: "Start working", opRef: latestOpRef })]);
	// The edit is steered despite the original message being in context.
	const sendSession = port.sends[0]?.sessionId;
	expect(sendSession).toBeDefined();
	expect(port.steers).toEqual([
		expect.objectContaining({
			sessionId: sendSession,
			text: expect.stringMatching(/\nActually, do this instead$/),
		}),
	]);
	expect(database?.inbox.turnRows(latestOpRef).find((row) => row.message_id === "edit-msg")).toMatchObject({
		state: "done",
		turn_role: "steer",
		turn_state: "done",
	});
	expect(lines.filter((line) => line.startsWith("steer_skip "))).toHaveLength(0);
	port.complete(latestOpRef, "done");
});

test("PR #337: after turn terminal and restart, an in-context message is never sent as trigger nor steered", async () => {
	// Regression: in-context messages closed as steers during the turn should not be re-sent as triggers after restart.
	const port = new ScriptedSessionPort();
	const logs: string[] = [];
	await harness(port, { contextMessageIds: ["in-context-msg"] }, (line) => logs.push(line));
	const now = Date.now();
	expect(
		database?.transaction((tx) =>
			database?.inbox.enqueue(tx, {
				messageId: "trigger",
				originKey: KEY,
				originRefJson: JSON.stringify(ORIGIN),
				body: "Trigger",
				receivedAt: new Date(now).toISOString(),
			}),
		),
	).toBe(true);
	expect(
		database?.transaction((tx) =>
			database?.inbox.enqueue(tx, {
				messageId: "in-context-msg",
				originKey: KEY,
				originRefJson: JSON.stringify(ORIGIN),
				body: "In context",
				receivedAt: new Date(now + 50).toISOString(),
			}),
		),
	).toBe(true);

	await manager?.notifyInbound(KEY);
	const triggerOpRef = latestOpRef;
	const sendCount = port.sends.length;
	const steerCount = port.steers.length;

	// The in-context message is closed as a steer of this turn.
	expect(database?.inbox.turnRows(triggerOpRef).find((row) => row.message_id === "in-context-msg")).toMatchObject({
		state: "done",
		turn_role: "steer",
		turn_state: "done",
	});

	// Complete the turn.
	port.complete(triggerOpRef, "reply");
	await eventually(() => database?.inbox.turnRow(triggerOpRef)?.turn_state === "done", "turn did not terminal");

	// Stop the manager.
	await manager?.stop();

	// Restart: fresh manager on the same database.
	manager = new PersonaSessionManager({
		database: database!,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		onTurnStart: ({ trigger }) => ({
			text: trigger.body,
		}),
	});

	await manager.recover();
	await manager.tick(KEY);

	// After restart: no new sends or steers for the closed message.
	expect(port.sends).toHaveLength(sendCount);
	expect(port.steers).toHaveLength(steerCount);
	// The inbound row is still done.
	expect(database?.inbox.turnRow(triggerOpRef)).toMatchObject({ state: "done", turn_state: "done" });
	const contextRow = database?.inbox.turnRows(triggerOpRef).find((row) => row.message_id === "in-context-msg");
	expect(contextRow).toMatchObject({ state: "done", turn_role: "steer", turn_state: "done" });
});

test("recovery and stop never scan or delete unrelated shared broker sessions", async () => {
	class SharedPort extends ScriptedSessionPort {
		readonly index = [
			{ sessionId: "unrelated-saved", live: false, lastActivityMs: 0 },
			{ sessionId: "unrelated-live", live: true, lastActivityMs: 0 },
			{ sessionId: "unrelated-unknown-age", live: false, lastActivityMs: undefined },
		];
		indexScans = 0;
		readonly deleted: string[] = [];
		async listSessions() {
			this.indexScans++;
			return this.index.map((row) => ({
				...row,
				cwd: "/shared-workspace",
				sessionPath: `/shared-sessions/${row.sessionId}.jsonl`,
			}));
		}
		async deleteSession(input: { sessionId: string }) {
			this.deleted.push(input.sessionId);
			return { deleted: true as const };
		}
	}
	const port = new SharedPort();
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));
	enqueue("m-1", "recover my pending message");
	await manager!.recover();
	await eventually(() => port.sends.length === 1, "pending recovery did not dispatch");
	const send = port.sends[0]!;
	expect(port.indexScans).toBe(0);
	expect(port.deleted).toEqual([]);
	await manager!.stop();
	expect(port.indexScans).toBe(0);
	expect(port.deleted).toEqual([]);

	manager = new PersonaSessionManager({
		database: database!,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		log: (line) => logs.push(line),
	});
	await manager.recover();
	expect(manager.state(KEY)).toBe("turn-running");
	expect(port.sends).toHaveLength(1);
	port.complete(send.opRef, "recovered reply");
	await manager.tick(KEY);
	await eventually(() => database?.inbox.turnRow(send.opRef)?.turn_state === "done", "recovered turn did not complete");
	await manager.stop();
	expect(port.indexScans).toBe(0);
	expect(port.deleted).toEqual([]);
	expect(logs.some((line) => line.startsWith("session_gc"))).toBe(false);
});

/** Reports a scripted context usage of a 1M-token window, like `context.get` on the turn's relay. */
class ContextUsagePort extends ScriptedSessionPort {
	percent: number | undefined = 1;
	readonly failing = new Set<string>();
	autoComplete = true;
	compactionStatus: SessionCompactionStatus = "succeeded";
	/** Replies for the next compactions, in order, e.g. an unknown outcome; then `compactionStatus`. */
	readonly nextCompactions: SessionCompactionResult[] = [];
	/** Outcomes for the next context reads, in order: a thrown read or an unreadable (undefined) usage. */
	readonly nextUsageReads: Array<"throw" | "undefined" | "real"> = [];
	/** How many sends had been made when each compaction ran. */
	readonly compactedAfterSends: number[] = [];

	constructor(options: { onBind?: (input: SessionBindInput) => string } = {}) {
		super({
			...options,
			onSend: (input, port) => {
				if (this.failing.has(input.text)) port.fail(input.opRef, "post-start failure");
				else if (this.autoComplete) port.complete(input.opRef, "ok");
			},
		});
	}

	/** Tokens scripted as added by the turn that produced the current sample. */
	turnAddedTokens: number | undefined;
	turnGrowthUnmeasured = false;
	async contextUsage(_input?: { sessionId: string }): Promise<SessionContextUsage | undefined> {
		const scripted = this.nextUsageReads.shift();
		if (scripted === "throw") throw new Error("context read failed");
		if (scripted === "undefined") return undefined;
		if (this.percent === undefined) return undefined;
		return {
			percent: this.percent,
			tokens: this.percent * 10_000,
			...(this.turnAddedTokens === undefined ? {} : { turnTokensAdded: this.turnAddedTokens }),
			...(this.turnGrowthUnmeasured ? { turnGrowthUnmeasured: true } : {}),
		};
	}

	/** Whether each compaction was sent on the session's relay. */
	readonly compactedOnRelay: boolean[] = [];

	override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
		this.compactedAfterSends.push(this.sends.length);
		this.compactedOnRelay.push(input.relay?.sessionId === input.sessionId);
		const scripted = this.nextCompactions.shift();
		if (scripted) return scripted;
		if (this.compactionStatus === "succeeded") this.percent = undefined;
		// The host's dispatcher answered, as a relay run reports.
		return { status: this.compactionStatus, answered: true };
	}
}

const PERSONA = "## SOUL.md\npersona rules";

async function preambleHarness(
	port: ScriptedSessionPort,
	lifecycle: {
		persona: () => string;
		bootstrap?: () => string | undefined;
		agentsMdSection?: () => string | undefined;
		rebuild?: () => Promise<string | undefined>;
		released?: (identity: { readonly turn: { readonly triggerMessageId: string } }) => void;
	},
	log?: (line: string) => void,
	timers?: Pick<ConstructorParameters<typeof PersonaSessionManager>[0], "setTimeout" | "clearTimeout" | "onBindHold">,
): Promise<void> {
	home = await mkdtemp(join(tmpdir(), "gajaeway-persona-preamble-"));
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database: database!,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		...(log ? { log } : {}),
		...timers,
		onTurnStart: ({ trigger }) => {
			const bootstrap = lifecycle.bootstrap?.();
			const agentsMdSection = lifecycle.agentsMdSection?.();
			return {
				text: trigger.body,
				systemPreamble: lifecycle.persona(),
				...(bootstrap ? { sessionBootstrap: bootstrap } : {}),
				...(agentsMdSection ? { agentsMdSection } : {}),
				...(lifecycle.rebuild ? { rebuildSessionBootstrap: lifecycle.rebuild } : {}),
				...(lifecycle.released ? { onReleased: (identity) => lifecycle.released?.(identity) } : {}),
			};
		},
	});
}

async function sendTurn(port: ScriptedSessionPort, body: string): Promise<string | undefined> {
	const before = port.sends.length;
	enqueue(`m-${before}-${body}`, body);
	await manager!.notifyInbound(KEY);
	await eventually(
		() => port.sends.length === before + 1 && manager!.state(KEY) === "idle",
		`turn ${body} did not settle`,
	);
	return port.sends[before]!.systemPreamble;
}

test("persona preamble rides the first send only while the context keeps growing", async () => {
	const port = new ContextUsagePort();
	let bootstrap: string | undefined = "bootstrap once";
	await preambleHarness(port, { persona: () => PERSONA, bootstrap: () => bootstrap });

	expect(await sendTurn(port, "first")).toBe(`${PERSONA}\n\nbootstrap once`);
	bootstrap = undefined;
	port.percent = 2;
	expect(await sendTurn(port, "second")).toBeUndefined();
	port.percent = 2;
	expect(await sendTurn(port, "same usage")).toBeUndefined();
	bootstrap = "bootstrap without persona";
	port.percent = 3;
	expect(await sendTurn(port, "bootstrap only")).toBe("bootstrap without persona");
	expect(new Set(port.sends.map((send) => send.sessionId)).size).toBe(1);
});

test("persona preamble is resent after the context shrank (compaction)", async () => {
	const port = new ContextUsagePort();
	await preambleHarness(port, { persona: () => PERSONA });
	// gjc compacted on its own: the actor's compaction line is never reached.
	port.percent = 15;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	port.percent = 15.5;
	expect(await sendTurn(port, "grown")).toBeUndefined();
	port.percent = 4;
	expect(await sendTurn(port, "after compaction")).toBe(PERSONA);
	port.percent = 4.5;
	expect(await sendTurn(port, "grown again")).toBeUndefined();
	expect(port.compactedAfterSends).toEqual([]);
});

test("persona preamble is resent when its text changes", async () => {
	const port = new ContextUsagePort();
	let persona = PERSONA;
	await preambleHarness(port, { persona: () => persona });
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	persona = `${PERSONA}\nnew rule`;
	port.percent = 2;
	expect(await sendTurn(port, "edited")).toBe(persona);
	port.percent = 3;
	expect(await sendTurn(port, "unchanged")).toBeUndefined();
});

test("persona preamble is resent on every send while context usage is unreadable", async () => {
	const port = new ContextUsagePort();
	port.percent = undefined;
	await preambleHarness(port, { persona: () => PERSONA });
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	expect(await sendTurn(port, "second")).toBe(PERSONA);
});

test("a failed turn makes the next send carry the persona preamble again", async () => {
	const port = new ContextUsagePort();
	port.failing.add("fails");
	await preambleHarness(port, { persona: () => PERSONA });
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	port.percent = 2;
	expect(await sendTurn(port, "fails")).toBeUndefined();
	port.percent = 2;
	expect(await sendTurn(port, "after failure")).toBe(PERSONA);
	expect(new Set(port.sends.map((send) => send.sessionId)).size).toBe(1);
});

test("a provider retry re-sends a preamble that the failed call may not have committed", async () => {
	const port = new ContextUsagePort();
	port.autoComplete = false;
	port.percent = 5;
	await preambleHarness(port, { persona: () => PERSONA });

	enqueue("provider-preamble-retry", "retry with persona");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0];
	if (!first) throw new Error("initial preamble-bearing request was not dispatched");
	expect(first.systemPreamble).toBe(PERSONA);
	port.fail(first.opRef, "Provider unavailable", {
		code: "provider_unavailable",
		outcome: { kind: "failed", phase: "post_start", category: "provider_transport", provenance: "agent_failed" },
	});

	await new Promise((resolve) => setTimeout(resolve, 1_500));
	await manager!.tick(KEY);
	const retry = port.sends[1];
	if (!retry) throw new Error("provider retry was not dispatched");
	expect(retry.systemPreamble).toBe(PERSONA);
	port.complete(retry.opRef, "completed after provider retry");
	await manager!.tick(KEY);
	await eventually(() => manager!.state(KEY) === "idle", "provider retry did not settle");
});

test("persona preamble is refreshed after the bounded number of sends without it", async () => {
	const port = new ContextUsagePort();
	await preambleHarness(port, { persona: () => PERSONA });
	const carried: boolean[] = [];
	for (let send = 0; send <= PERSONA_PREAMBLE_REFRESH_SENDS; send++) {
		// Growing, but below the compaction line throughout.
		port.percent = 1 + send * 0.5;
		carried.push((await sendTurn(port, `turn ${send}`)) === PERSONA);
	}
	expect(port.compactedAfterSends).toEqual([]);
	expect(carried.map((value, index) => (value ? index : -1)).filter((index) => index >= 0)).toEqual([
		0,
		PERSONA_PREAMBLE_REFRESH_SENDS,
	]);
});

/** Percent of the fake 1M-token window at which the actor compacts. */
const COMPACTION_PERCENT = PERSONA_COMPACTION_TOKENS / 10_000;

test("a session at the compaction line is compacted before the send, which carries the persona again", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line));
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT - 0.01;
	expect(await sendTurn(port, "just under the line")).toBeUndefined();
	expect(port.compactedAfterSends).toEqual([]);

	port.percent = COMPACTION_PERCENT;
	expect(await sendTurn(port, "at the line")).toBe(PERSONA);
	expect(port.compactedAfterSends).toEqual([2]);
	// On the session's own relay, so the host's ordered reply comes back unaltered.
	expect(port.compactedOnRelay).toEqual([true]);
	expect(
		logs.some(
			(line) =>
				line.startsWith("persona_compaction ") &&
				line.includes(`tokens=${PERSONA_COMPACTION_TOKENS}`) &&
				line.includes("status=succeeded"),
		),
	).toBe(true);
	expect(logs.some((line) => line.startsWith("persona_preamble ") && line.includes("reason=compacted"))).toBe(true);

	// Regrowing from the compacted size rides the copy the compacted send put back.
	port.percent = 3;
	expect(await sendTurn(port, "after compaction")).toBeUndefined();
	expect(port.compactedAfterSends).toEqual([2]);
	expect(new Set(port.sends.map((send) => send.sessionId)).size).toBe(1);
});

test("a send after a compaction or a context drop carries the session bootstrap again", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	let rebuilt = 0;
	let initialBootstrap: string | undefined = "bootstrap once";
	await preambleHarness(
		port,
		{
			persona: () => PERSONA,
			bootstrap: () => initialBootstrap,
			rebuild: async () => {
				rebuilt++;
				return "bootstrap again";
			},
		},
		(line) => logs.push(line),
	);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(`${PERSONA}\n\nbootstrap once`);
	initialBootstrap = undefined;
	port.percent = COMPACTION_PERCENT - 1;
	expect(await sendTurn(port, "growing")).toBeUndefined();
	expect(rebuilt).toBe(0);

	port.percent = COMPACTION_PERCENT;
	expect(await sendTurn(port, "at the line")).toBe(`${PERSONA}\n\nbootstrap again`);
	expect(port.compactedAfterSends).toEqual([2]);
	expect(rebuilt).toBe(1);

	// Successful compaction leaves post-compaction usage unknown; the accepted
	// compacted send consumed the resend, and the first readable sample sets the
	// numeric baseline without resending again.
	port.percent = COMPACTION_PERCENT - 1;
	expect(await sendTurn(port, "regrown")).toBeUndefined();
	expect(rebuilt).toBe(1);
	// gjc compacted on its own between turns: the usage reads lower than before.
	port.percent = COMPACTION_PERCENT - 5;
	expect(await sendTurn(port, "shrank")).toBe(`${PERSONA}\n\nbootstrap again`);
	expect(rebuilt).toBe(2);
	expect(
		logs.filter((line) => line.startsWith("persona_bootstrap_resent ")).map((line) => line.match(/reason=\w+/)?.[0]),
	).toEqual(["reason=compacted", "reason=context_shrank"]);
});

test("a frame-budget omission keeps the rebuild pending until a bootstrap-bearing send is accepted", async () => {
	const port = new ContextUsagePort();
	await preambleHarness(port, {
		persona: () => PERSONA,
		rebuild: async () => "restored",
		agentsMdSection: () => "workspace",
	});
	const send = port.send.bind(port);
	port.send = async (input) => {
		input.onRebuildOmitted?.();
		return send({ ...input, systemPreamble: input.systemPreambleWithoutRebuild });
	};
	port.percent = COMPACTION_PERCENT;
	expect(await sendTurn(port, "near limit")).toBe(`${PERSONA}\n\nworkspace`);
	port.send = send;
	port.percent = 3;
	expect(await sendTurn(port, "smaller")).toBe(`${PERSONA}\n\nrestored\n\nworkspace`);
	expect(await sendTurn(port, "steady")).toBe("workspace");
});

test("the first turn after restart rebuilds the bootstrap when it immediately compacts", async () => {
	const port = new ContextUsagePort();
	let rebuilt = 0;
	// A new actor has no preamble history or one-time bootstrap after restart.
	await preambleHarness(port, {
		persona: () => PERSONA,
		rebuild: async () => {
			rebuilt++;
			return "bootstrap after restart";
		},
	});
	port.percent = COMPACTION_PERCENT;

	expect(await sendTurn(port, "first after restart")).toBe(`${PERSONA}\n\nbootstrap after restart`);
	expect(port.compactedAfterSends).toEqual([0]);
	expect(port.compactedOnRelay).toEqual([true]);
	expect(rebuilt).toBe(1);

	port.percent = 3;
	expect(await sendTurn(port, "growing after restart")).toBeUndefined();
	expect(port.compactedAfterSends).toEqual([0]);
	expect(rebuilt).toBe(1);
	port.percent = 4;
	expect(await sendTurn(port, "after baseline")).toBeUndefined();
	expect(rebuilt).toBe(1);
});

test("a changed persona and AGENTS.md update do not mask a context drop or replace the rebuilt bootstrap", async () => {
	const port = new ContextUsagePort();
	let persona = PERSONA;
	let agentsMdSection: string | undefined;
	let rebuilt = 0;
	await preambleHarness(port, {
		persona: () => persona,
		agentsMdSection: () => agentsMdSection,
		rebuild: async () => {
			rebuilt++;
			return "bootstrap again";
		},
	});
	port.percent = COMPACTION_PERCENT - 1;
	expect(await sendTurn(port, "first")).toBe(`${PERSONA}\n\nbootstrap again`);
	expect(rebuilt).toBe(1);

	persona = `${PERSONA}\nnew rule`;
	agentsMdSection = "## AGENTS.md\nupdated workspace instructions";
	port.percent = COMPACTION_PERCENT - 5;
	expect(await sendTurn(port, "changed and shrank")).toBe(`${persona}\n\nbootstrap again\n\n${agentsMdSection}`);
	expect(rebuilt).toBe(2);
	expect(port.compactedAfterSends).toEqual([]);

	agentsMdSection = undefined;
	port.percent = COMPACTION_PERCENT - 4;
	expect(await sendTurn(port, "growing with updated persona")).toBeUndefined();
	expect(rebuilt).toBe(2);
});

test("a bootstrap that cannot be rebuilt leaves the compacted send with the persona alone", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	let outcome: "throw" | "nothing" = "throw";
	await preambleHarness(
		port,
		{
			persona: () => PERSONA,
			rebuild: async () => {
				if (outcome === "throw") throw new Error("memory unreadable");
				return undefined;
			},
		},
		(line) => logs.push(line),
	);
	port.percent = COMPACTION_PERCENT - 1;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT - 5;
	expect(await sendTurn(port, "shrank, rebuild throws")).toBe(PERSONA);
	expect(logs.filter((line) => line.startsWith("persona_bootstrap_resend_failed "))).toHaveLength(2);
	outcome = "nothing";
	port.percent = COMPACTION_PERCENT - 9;
	expect(await sendTurn(port, "shrank, nothing to rebuild")).toBe(PERSONA);
	expect(logs.some((line) => line.startsWith("persona_bootstrap_resent "))).toBe(false);
	expect(port.sends.map((send) => send.text)).toEqual([
		"first",
		"shrank, rebuild throws",
		"shrank, nothing to rebuild",
	]);
});

test("a send that already carries the epoch's bootstrap does not rebuild it", async () => {
	const port = new ContextUsagePort();
	let rebuilt = 0;
	let bootstrap: string | undefined = "bootstrap once";
	await preambleHarness(port, {
		persona: () => PERSONA,
		bootstrap: () => bootstrap,
		rebuild: async () => {
			rebuilt++;
			return "bootstrap again";
		},
	});
	port.percent = COMPACTION_PERCENT - 1;
	expect(await sendTurn(port, "first")).toBe(`${PERSONA}\n\nbootstrap once`);
	bootstrap = "bootstrap for the new epoch";
	port.percent = COMPACTION_PERCENT - 5;
	expect(await sendTurn(port, "shrank with its own bootstrap")).toBe(`${PERSONA}\n\nbootstrap for the new epoch`);
	expect(rebuilt).toBe(0);
});

test("a pre-upgrade bootstrapped session with a completed compaction rebuilds its bootstrap once", async () => {
	const port = new ContextUsagePort();
	let rebuilt = 0;
	await preambleHarness(port, {
		persona: () => PERSONA,
		rebuild: async () => {
			rebuilt++;
			return "base-version bootstrap";
		},
	});
	// Base-version sessions persisted bootstrap completion without the new
	// scoped context checkpoint; a completed compaction left no unresolved fence.
	database!.core.metaDelete(`bootstrap-context:${KEY}`);
	port.percent = 3;
	expect(await sendTurn(port, "first after upgrade")).toBe(`${PERSONA}\n\nbase-version bootstrap`);
	expect(rebuilt).toBe(1);
	port.percent = 4;
	expect(await sendTurn(port, "growing after migration")).toBeUndefined();
	expect(rebuilt).toBe(1);
});

test("a bounded persona refresh does not rebuild the bootstrap without context loss", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	let rebuilt = 0;
	await preambleHarness(
		port,
		{
			persona: () => PERSONA,
			rebuild: async () => {
				rebuilt++;
				return "refresh bootstrap";
			},
		},
		(line) => logs.push(line),
	);
	const carried: boolean[] = [];
	for (let send = 0; send <= PERSONA_PREAMBLE_REFRESH_SENDS; send++) {
		port.percent = 1 + send * 0.5;
		carried.push((await sendTurn(port, `turn ${send}`))?.includes("refresh bootstrap") ?? false);
	}
	expect(carried.map((value, index) => (value ? index : -1)).filter((index) => index >= 0)).toEqual([0]);
	expect(rebuilt).toBe(1);
	expect(
		logs.some(
			(line) =>
				line.startsWith("persona_preamble ") && line.includes(`origin=${KEY}`) && line.includes("reason=refresh"),
		),
	).toBe(true);
	expect(
		logs.some(
			(line) =>
				line.startsWith("persona_bootstrap_resent ") &&
				line.includes(`origin=${KEY}`) &&
				line.includes("reason=refresh"),
		),
	).toBe(false);
});

test("unreadable usage consumes the bootstrap resend and baselines when usage becomes readable", async () => {
	const port = new ContextUsagePort();
	let rebuilt = 0;
	await preambleHarness(port, {
		persona: () => PERSONA,
		rebuild: async () => {
			rebuilt++;
			return "base-version bootstrap";
		},
	});
	database!.core.metaDelete(`bootstrap-context:${KEY}`);
	port.percent = 3;
	port.nextUsageReads.push("undefined");
	expect(await sendTurn(port, "first after upgrade")).toBe(`${PERSONA}\n\nbase-version bootstrap`);
	expect(rebuilt).toBe(1);
	port.percent = 3;
	port.nextUsageReads.push("undefined");
	expect(await sendTurn(port, "still unreadable")).toBe(PERSONA);
	expect(rebuilt).toBe(1);
	port.percent = 2;
	expect(await sendTurn(port, "readable baseline")).toBeUndefined();
	expect(rebuilt).toBe(1);
	expect(database!.core.metaGet(`bootstrap-context:${KEY}`)).toMatch(/2$/);
	port.percent = 1;
	expect(await sendTurn(port, "shrank")).toBe(`${PERSONA}\n\nbase-version bootstrap`);
	expect(rebuilt).toBe(2);
	port.percent = 2;
	expect(await sendTurn(port, "growing")).toBeUndefined();
	expect(rebuilt).toBe(2);
});

test("a resend that omits the rebuilt bootstrap retries on the next turn", async () => {
	const port = new ContextUsagePort();
	let rebuilt = 0;
	let initialBootstrap: string | undefined = "initial";
	await preambleHarness(port, {
		persona: () => PERSONA,
		bootstrap: () => initialBootstrap,
		agentsMdSection: () => "workspace",
		rebuild: async () => {
			rebuilt++;
			return "restored";
		},
	});
	const send = port.send.bind(port);
	let omitted = false;
	port.send = async (input) => {
		if (!omitted && input.systemPreamble?.includes("restored")) {
			omitted = true;
			input.onRebuildOmitted?.();
			return send({ ...input, systemPreamble: input.systemPreambleWithoutRebuild });
		}
		return send(input);
	};
	port.percent = 10;
	expect(await sendTurn(port, "first")).toBe(`${PERSONA}\n\ninitial\n\nworkspace`);
	initialBootstrap = undefined;
	port.percent = 4;
	expect(await sendTurn(port, "shrink omits bootstrap")).toBe(`${PERSONA}\n\nworkspace`);
	port.percent = 5;
	expect(await sendTurn(port, "retry carries bootstrap")).toBe(`${PERSONA}\n\nrestored\n\nworkspace`);
	port.percent = 6;
	expect(await sendTurn(port, "settled")).toBe("workspace");
	expect(rebuilt).toBe(2);
});

test("a context-shrink resend retries with bootstrap after an accepted provider failure", async () => {
	const port = new ContextUsagePort();
	port.autoComplete = false;
	let rebuilt = 0;
	await preambleHarness(port, {
		persona: () => PERSONA,
		rebuild: async () => {
			rebuilt++;
			return "base-version bootstrap";
		},
	});
	const send = async (body: string): Promise<string | undefined> => {
		const before = port.sends.length;
		enqueue(`retry-${before}-${body}`, body);
		await manager!.notifyInbound(KEY);
		await eventually(() => port.sends.length === before + 1, `turn ${body} did not send`);
		return port.sends[before]!.systemPreamble;
	};
	port.percent = 10;
	expect(await send("first")).toBe(`${PERSONA}\n\nbase-version bootstrap`);
	port.complete(port.sends[0]!.opRef, "ok");
	await eventually(() => manager!.state(KEY) === "idle", "first turn did not settle");
	port.percent = 4;
	expect(await send("shrink")).toBe(`${PERSONA}\n\nbase-version bootstrap`);
	expect(rebuilt).toBe(2);
	port.fail(port.sends[1]!.opRef, "post-start failure", {
		code: "error",
		outcome: { code: "error", phase: "post_start", category: "provider_transport", provenance: "agent_failed" },
	});
	await Bun.sleep(1250);
	await eventually(() => port.sends.length === 3, "provider retry did not resend");
	expect(port.sends[2]!.systemPreamble).toBe(`${PERSONA}\n\nbase-version bootstrap`);
	expect(rebuilt).toBe(3);
	port.complete(port.sends[2]!.opRef, "ok");
	await eventually(() => manager!.state(KEY) === "idle", "provider retry did not settle");
	expect(database!.inbox.turnRow(port.sends[2]!.opRef)?.turn_state).toBe("done");
});

test("a compaction that does not succeed still sends the turn on the same session", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line));
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	port.compactionStatus = "failed";
	port.percent = COMPACTION_PERCENT + 5;
	expect(await sendTurn(port, "compaction fails")).toBeUndefined();
	port.compactionStatus = "unavailable";
	port.percent = COMPACTION_PERCENT + 6;
	expect(await sendTurn(port, "compaction unavailable")).toBeUndefined();
	expect(port.compactedAfterSends).toEqual([1, 2]);
	expect(port.sends.map((send) => send.text)).toEqual(["first", "compaction fails", "compaction unavailable"]);
	expect(new Set(port.sends.map((send) => send.sessionId)).size).toBe(1);
	expect(
		logs.filter((line) => line.startsWith("persona_compaction ")).map((line) => line.match(/status=\w+/)?.[0]),
	).toEqual(["status=failed", "status=unavailable"]);
});

test("a compaction that gjc answered with a failure logs its code and the turn is still sent", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line));
	port.percent = COMPACTION_PERCENT + 5;
	// gjc reports a finished compaction failure (e.g. nothing to compact) as operation_failed.
	port.nextCompactions.push({ status: "failed", code: "operation_failed" });
	await sendTurn(port, "after a failed compaction");
	expect(
		logs
			.filter((line) => line.startsWith("persona_compaction "))
			.map((line) => line.match(/status=\w+( code=\w+)?/)?.[0]),
	).toEqual(["status=failed code=operation_failed"]);
});

test("a non-reducing compaction is pending, then logged as a noop instead of succeeded", async () => {
	class UnverifiedNoopPort extends ContextUsagePort {
		override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
			this.compactedAfterSends.push(this.sends.length);
			this.compactedOnRelay.push(input.relay?.sessionId === input.sessionId);
			this.percent = undefined;
			return { status: "succeeded", answered: true, effectUnverified: true };
		}
	}
	const port = new UnverifiedNoopPort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT + 5;
	expect(await sendTurn(port, "pending")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT + 6;
	expect(await sendTurn(port, "noop observed")).toBe(PERSONA);
	expect(
		logs.filter((line) => line.startsWith("persona_compaction ")).map((line) => line.match(/status=\w+/)?.[0]),
	).toEqual(["status=pending", "status=pending"]);
	expect(logs.some((line) => line.startsWith("persona_compaction_noop ") && line.includes("noops=1"))).toBe(true);
	expect(logs.some((line) => line.startsWith("persona_compaction ") && line.includes("status=succeeded"))).toBe(false);
	expect(new Set(port.sends.map((send) => send.sessionId)).size).toBe(1);
});

test("an unverified compaction stays pending until the next context reading confirms reduction", async () => {
	class UnverifiedCompactionPort extends ContextUsagePort {
		override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
			this.compactedAfterSends.push(this.sends.length);
			this.compactedOnRelay.push(input.relay?.sessionId === input.sessionId);
			this.percent = undefined;
			return { status: "succeeded", answered: true, effectUnverified: true };
		}
	}
	const port = new UnverifiedCompactionPort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line));
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT;
	expect(await sendTurn(port, "compacted pending")).toBe(PERSONA);
	expect(logs.some((line) => line.startsWith("persona_compaction ") && line.includes("status=pending"))).toBe(true);
	expect(logs.some((line) => line.startsWith("persona_compaction ") && line.includes("status=succeeded"))).toBe(false);

	port.percent = 3;
	expect(await sendTurn(port, "after verified")).toBeUndefined();
	expect(
		logs.some(
			(line) =>
				line.startsWith("persona_compaction_verified ") &&
				line.includes("status=succeeded") &&
				line.includes(`tokens_before=${PERSONA_COMPACTION_TOKENS}`) &&
				line.includes("tokens_after=30000"),
		),
	).toBe(true);
	expect(port.compactedAfterSends).toEqual([1]);
});

test("repeated unverified non-reducing compactions rotate the origin to a fresh session", async () => {
	class UnverifiedNoopPort extends ContextUsagePort {
		override async contextUsage(input?: { sessionId: string }): Promise<SessionContextUsage | undefined> {
			if (input && input.sessionId !== "session-e0") return { percent: 1, tokens: 10_000 };
			return await super.contextUsage(input);
		}
		override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
			this.compactedAfterSends.push(this.sends.length);
			this.compactedOnRelay.push(input.relay?.sessionId === input.sessionId);
			this.percent = undefined;
			return { status: "succeeded", answered: true, effectUnverified: true };
		}
	}
	const port = new UnverifiedNoopPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT + 5;
	expect(await sendTurn(port, "pending first")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT + 6;
	expect(await sendTurn(port, "pending second")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT + 7;
	expect(await sendTurn(port, "after repeated noops")).toBe(PERSONA);
	expect(port.sends.map((send) => send.text)).toEqual([
		"first",
		"pending first",
		"pending second",
		"after repeated noops",
	]);
	expect(port.sends[3]).toMatchObject({ text: "after repeated noops", sessionId: "session-e1" });
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ sessionId: "session-e1", epoch: 1 });
	expect(logs.some((line) => line.startsWith("persona_compaction_noop ") && line.includes("noops=2"))).toBe(true);
	expect(logs.some((line) => line.startsWith("persona_compaction_escalated ") && line.includes("reason=noop"))).toBe(
		true,
	);
	expect(logs.some((line) => line.startsWith("persona_compaction ") && line.includes("status=succeeded"))).toBe(false);
});

test("a second noop survives a restart between its durable intent and the rotation transaction", async () => {
	class UnverifiedNoopPort extends ContextUsagePort {
		override async contextUsage(input?: { sessionId: string }): Promise<SessionContextUsage | undefined> {
			if (input && input.sessionId !== "session-e0") return { percent: 1, tokens: 10_000 };
			return await super.contextUsage(input);
		}
		override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
			this.compactedAfterSends.push(this.sends.length);
			this.compactedOnRelay.push(input.relay?.sessionId === input.sessionId);
			this.percent = undefined;
			return { status: "succeeded", answered: true, effectUnverified: true };
		}
	}
	const port = new UnverifiedNoopPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	let armCrash = false;
	let crashed = false;
	await preambleHarness(
		port,
		{
			persona: () => PERSONA,
			released: (identity) => {
				if (identity.turn.triggerMessageId === "m-second-noop") armCrash = true;
			},
		},
		(line) => logs.push(line),
		FAST_RETRY,
	);
	const initialStore = database!;
	const originalTransaction = initialStore.transaction.bind(initialStore);
	initialStore.transaction = ((operation: (tx: never) => unknown) => {
		if (armCrash) {
			armCrash = false;
			crashed = true;
			throw new Error("simulated restart before rotation commit");
		}
		return originalTransaction(operation as never);
	}) as typeof initialStore.transaction;
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT + 5;
	expect(await sendTurn(port, "pending first")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT + 6;
	expect(await sendTurn(port, "pending second")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT + 7;
	enqueue("m-second-noop", "after repeated noops");
	void manager!.notifyInbound(KEY).catch(() => undefined);
	await eventually(() => crashed, "the simulated restart boundary was not reached");
	await manager!.stop();
	const sendsBeforeRestart = port.sends.length;
	const intent = database!.core.metaGet(`compaction-escalation:${KEY}`);
	expect(intent).toBeDefined();

	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		submissionRetryDelayMs: 1,
		log: (line) => logs.push(line),
		onTurnStart: ({ trigger }) => ({ text: trigger.body, systemPreamble: PERSONA }),
	});
	await manager.recover();
	await eventually(
		() => port.sends.length === sendsBeforeRestart + 1 && manager!.state(KEY) === "idle",
		"the recovered actor did not rotate and send on a fresh session",
	);
	expect(database.core.metaGet(`compaction-escalation:${KEY}`)).toBeUndefined();
	expect(database.core.metaGet(`compaction-effect:${KEY}`)).toBeUndefined();
	expect(port.sends.at(-1)).toMatchObject({ text: "after repeated noops", sessionId: "session-e1" });
	expect(database.bindings.getSessionRecord(KEY)).toMatchObject({ sessionId: "session-e1", epoch: 1 });
	expect(
		logs.filter((line) => line.startsWith("persona_compaction_escalated ") && line.includes("reason=noop")),
	).toHaveLength(1);
	const sendsAfterRecovery = port.sends.length;
	await manager.recover();
	await manager.tick(KEY);
	expect(port.sends).toHaveLength(sendsAfterRecovery);
	expect(database.bindings.getSessionRecord(KEY)).toMatchObject({ sessionId: "session-e1", epoch: 1 });
});

test("an unmeasured post-compaction turn growth makes compaction verification inconclusive, not a noop", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT + 5;
	port.nextCompactions.push({ status: "succeeded", answered: true, effectUnverified: true });
	expect(await sendTurn(port, "pending verification")).toBe(PERSONA);
	port.percent = COMPACTION_PERCENT - 1;
	port.turnGrowthUnmeasured = true;
	expect(await sendTurn(port, "inconclusive sample")).toBeUndefined();
	expect(logs.some((line) => line.startsWith("persona_compaction_inconclusive "))).toBe(true);
	expect(logs.some((line) => line.startsWith("persona_compaction_noop "))).toBe(false);
	expect(logs.some((line) => line.startsWith("persona_compaction_verified "))).toBe(false);
	expect(database!.core.metaGet(`compaction-effect:${KEY}`)).toBeUndefined();
	expect(database!.core.metaGet(`compaction-escalation:${KEY}`)).toBeUndefined();
	expect(new Set(port.sends.map((send) => send.sessionId)).size).toBe(1);
});

test("an unanswered-barrier retry with no readable baseline keeps unverified compaction inconclusive", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	const sessionId = database!.bindings.getSessionRecord(KEY)!.sessionId;
	// The unverified run has no baseline; existing noop/escalation state must not be cleared.
	database!.core.metaSet(`compaction-effect:${KEY}`, JSON.stringify({ sessionId, noops: 1 }));
	const staleEscalation = JSON.stringify({ sessionId, epoch: 0, opRef: "stale-op", attempts: 2 });
	database!.core.metaSet(`compaction-escalation:${KEY}`, staleEscalation);
	port.nextUsageReads.push("real", "throw");
	await heldByUnresolvedCompaction(
		port,
		logs,
		"held after unverified barrier",
		{ status: "failed", code: "timeout", outcomeUnknown: true },
		{ status: "succeeded", answered: true, effectUnverified: true },
	);
	await eventually(
		() => port.sends.length === 2 && manager!.state(KEY) === "idle",
		"the held turn was not sent after the inconclusive barrier",
	);
	expect(port.sends[1]).toMatchObject({ text: "held after unverified barrier" });
	expect(logs.some((line) => line.startsWith("persona_compaction ") && line.includes("status=succeeded"))).toBe(false);
	expect(
		logs.some(
			(line) =>
				line.startsWith("persona_compaction ") &&
				line.includes("status=inconclusive") &&
				line.includes("evidence=unverified_no_baseline") &&
				line.includes("after=unresolved"),
		),
	).toBe(true);
	expect(database!.core.metaGet(`compaction-unresolved:${KEY}`)).toBeUndefined();
	const effect = JSON.parse(database!.core.metaGet(`compaction-effect:${KEY}`) ?? "null");
	expect(effect).toMatchObject({ sessionId, noops: 1 });
	expect(database!.core.metaGet(`compaction-escalation:${KEY}`)).toBe(staleEscalation);
});

test("a later proven compaction clears a stale compaction escalation intent", async () => {
	const port = new ContextUsagePort();
	await preambleHarness(port, { persona: () => PERSONA });
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	const sessionId = database!.bindings.getSessionRecord(KEY)!.sessionId;
	database!.core.metaSet(`compaction-effect:${KEY}`, JSON.stringify({ sessionId, noops: 1 }));
	database!.core.metaSet(
		`compaction-escalation:${KEY}`,
		JSON.stringify({ sessionId, epoch: 0, opRef: "stale-op", attempts: 2 }),
	);
	port.percent = COMPACTION_PERCENT + 5;
	expect(await sendTurn(port, "proven compaction")).toBe(PERSONA);
	expect(database!.core.metaGet(`compaction-effect:${KEY}`)).toBeUndefined();
	expect(database!.core.metaGet(`compaction-escalation:${KEY}`)).toBeUndefined();
});

test("stale or malformed compaction escalation intents are discarded during recovery", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	const STALE_KEY = "loopback/loopback/stale-intent";
	database!.core.metaSet(`compaction-escalation:${KEY}`, "{not-json");
	database!.core.metaSet(
		`compaction-escalation:${STALE_KEY}`,
		JSON.stringify({ sessionId: "gone", epoch: 0, opRef: "missing-op", attempts: 2 }),
	);
	await manager!.recover();
	expect(database!.core.metaGet(`compaction-escalation:${KEY}`)).toBeUndefined();
	expect(database!.core.metaGet(`compaction-escalation:${STALE_KEY}`)).toBeUndefined();
	expect(
		logs.some(
			(line) =>
				line.startsWith("persona_compaction_escalation_discarded ") &&
				line.includes(`origin=${STALE_KEY}`) &&
				line.includes("opRef=missing-op"),
		),
	).toBe(true);
});

test("an effective compaction followed by a turn adding at least as many tokens is verified, not a noop", async () => {
	class UnverifiedCompactionPort extends ContextUsagePort {
		override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
			this.compactedAfterSends.push(this.sends.length);
			this.compactedOnRelay.push(input.relay?.sessionId === input.sessionId);
			this.percent = undefined;
			return { status: "succeeded", answered: true, effectUnverified: true };
		}
	}
	const port = new UnverifiedCompactionPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);

	// Compaction #1 observes 205_000 tokens. It removes 20_000, then the turn adds
	// 30_000 (persona/prompt plus tool activity), so the post-turn sample is
	// 215_000 even though the compaction reduced the context.
	port.percent = 20.5;
	expect(await sendTurn(port, "compacted first")).toBe(PERSONA);
	port.percent = 21.5;
	port.turnAddedTokens = 30_000;
	expect(await sendTurn(port, "verified first")).toBe(PERSONA);

	// Compaction #2 observes 215_000 tokens, removes 20_000, and its turn adds
	// 30_000 again -> 225_000.
	port.percent = 22.5;
	port.turnAddedTokens = 30_000;
	expect(await sendTurn(port, "verified second")).toBe(PERSONA);

	expect(new Set(port.sends.map((send) => send.sessionId))).toEqual(new Set(["session-e0"]));
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ sessionId: "session-e0", epoch: 0 });
	expect(logs.some((line) => line.startsWith("persona_compaction_noop "))).toBe(false);
	expect(logs.filter((line) => line.startsWith("persona_compaction_verified ")).length).toBe(2);
	expect(logs.some((line) => line.startsWith("persona_compaction_escalated "))).toBe(false);
});

test("repeated non-reducing compactions still rotate after two when turn growth is estimated", async () => {
	class UnverifiedCompactionPort extends ContextUsagePort {
		override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
			this.compactedAfterSends.push(this.sends.length);
			this.compactedOnRelay.push(input.relay?.sessionId === input.sessionId);
			this.percent = undefined;
			return { status: "succeeded", answered: true, effectUnverified: true };
		}
	}
	const port = new UnverifiedCompactionPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);

	// The compaction observes 205_000 tokens and removes none; the next turn adds
	// 7_500 tokens, still above the pre-compaction baseline after subtracting the
	// conservative 5_000-token turn growth estimate.
	port.percent = 20.5;
	expect(await sendTurn(port, "noop first")).toBe(PERSONA);
	port.percent = 21.25;
	port.turnAddedTokens = 5_000;
	expect(await sendTurn(port, "noop second")).toBe(PERSONA);
	port.percent = 22;
	port.turnAddedTokens = 5_000;
	expect(await sendTurn(port, "after true noops")).toBe(PERSONA);

	expect(port.sends.map((send) => send.text)).toEqual(["first", "noop first", "noop second", "after true noops"]);
	expect(port.sends[3]).toMatchObject({ text: "after true noops", sessionId: "session-e1" });
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ sessionId: "session-e1", epoch: 1 });
	expect(logs.some((line) => line.startsWith("persona_compaction_noop ") && line.includes("noops=2"))).toBe(true);
	expect(logs.some((line) => line.startsWith("persona_compaction_escalated ") && line.includes("reason=noop"))).toBe(
		true,
	);
});

/** Shortens the pre-send retry backoff (2 s, 4 s, ...) so held turns retry within a test. */
const FAST_RETRY = {
	setTimeout: (work: () => void, delayMs: number) => setTimeout(work, Math.min(delayMs, 20)),
	clearTimeout: (timer: unknown) => clearTimeout(timer as ReturnType<typeof setTimeout>),
};

async function heldByUnresolvedCompaction(
	port: ContextUsagePort,
	logs: string[],
	body: string,
	...replies: SessionCompactionResult[]
): Promise<void> {
	port.nextCompactions.push(...replies);
	port.percent = COMPACTION_PERCENT + 5;
	enqueue(`m-${body}`, body);
	await manager!.notifyInbound(KEY);
	await eventually(
		() => logs.some((line) => line.startsWith("send_pre_send_requeue stage=prepare_context")),
		"an unresolved compaction did not return the turn to pending",
	);
}

for (const reply of [
	{ status: "failed", code: "timeout", outcomeUnknown: true },
	{ status: "failed", outcomeUnknown: true },
] as const satisfies readonly SessionCompactionResult[]) {
	test(`a compaction that may still be running (${reply.code ?? "no gjc answer"}) holds the send until its context lands below the line`, async () => {
		const port = new ContextUsagePort();
		const logs: string[] = [];
		await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line));
		port.percent = 5;
		expect(await sendTurn(port, "first")).toBe(PERSONA);
		// Stays held while the host is still compacting: no send, no steer.
		await heldByUnresolvedCompaction(port, logs, "held", reply);
		expect(port.sends.map((send) => send.text)).toEqual(["first"]);
		expect(port.steers).toHaveLength(0);
		expect(logs.some((line) => line.startsWith("persona_compaction ") && line.includes("outcome=unknown"))).toBe(true);

		// The run lands; the retry reads the smaller context and sends once,
		// with the persona again and without a second compaction.
		port.percent = 3;
		const retried = () => port.sends.length === 2 && manager!.state(KEY) === "idle";
		for (let attempt = 0; attempt < 100 && !retried(); attempt++) await Bun.sleep(50);
		expect(retried(), "held turn was not sent after its compaction landed").toBe(true);
		expect(port.sends[1]).toMatchObject({ text: "held", systemPreamble: PERSONA });
		expect(port.compactedAfterSends).toEqual([1]);
		expect(logs.some((line) => line.startsWith("persona_compaction_resolved "))).toBe(true);
	});
}

for (const read of ["throw", "undefined", "above"] as const) {
	test(`an unresolved compaction with a ${read === "above" ? "context still above the line" : read === "throw" ? "failed context read" : "unreadable context"} sends only after a second compaction answers`, async () => {
		let releaseBarrier!: () => void;
		const barrier = new Promise<void>((resolve) => {
			releaseBarrier = resolve;
		});
		class BarrierPort extends ContextUsagePort {
			override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
				const first = this.compactedAfterSends.length === 0;
				const result = await super.runCompaction(input);
				// gjc orders the second run behind the first; it answers once both are done.
				if (!first) await barrier;
				return result;
			}
		}
		const port = new BarrierPort();
		const logs: string[] = [];
		await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
		// The first read sees the large context; the retry's read is the case under test.
		if (read !== "above") port.nextUsageReads.push("real", read);
		await heldByUnresolvedCompaction(port, logs, "held", { status: "failed", code: "timeout", outcomeUnknown: true });
		await eventually(() => port.compactedAfterSends.length === 2, "no second compaction was run");
		// An unreadable or still-large context is not evidence the first run is over.
		await Bun.sleep(30);
		expect(port.sends).toHaveLength(0);
		expect(port.steers).toHaveLength(0);

		releaseBarrier();
		await eventually(() => port.sends.length === 1 && manager!.state(KEY) === "idle", "held turn was not sent");
		expect(port.sends[0]).toMatchObject({ text: "held", systemPreamble: PERSONA });
		expect(port.compactedAfterSends).toEqual([0, 0]);
		expect(logs.some((line) => line.startsWith("persona_compaction ") && line.includes("after=unresolved"))).toBe(true);
	});
}

test("behind an unresolved compaction, refused runs keep holding and an answered failure over a context still above the line sends without claiming compaction", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	// Neither a frame never written nor a refusal before the host's ordered
	// dispatch proves the first run ended, and neither is left pending, so each
	// retry sends one barrier. The dispatcher's own failure (e.g. already
	// compacted) clears the chain; the context is read again and is still above
	// the line, so the turn is not reported compacted.
	await heldByUnresolvedCompaction(
		port,
		logs,
		"held",
		{ status: "failed", code: "timeout", outcomeUnknown: true },
		{ status: "failed", code: "relay_unwritten" },
		{ status: "failed", code: "session_quiescing" },
		{ status: "failed", code: "internal", answered: true },
	);
	await eventually(() => port.sends.length === 2 && manager!.state(KEY) === "idle", "held turn was not sent");
	expect(port.sends[1]).toMatchObject({ text: "held" });
	expect(port.sends[1]!.systemPreamble).toBeUndefined();
	expect(port.compactedAfterSends).toEqual([1, 1, 1, 1]);
	expect(logs.filter((line) => line.startsWith("send_pre_send_requeue stage=prepare_context"))).toHaveLength(3);
	expect(
		logs
			.filter((line) => line.startsWith("persona_compaction "))
			.map((line) => line.match(/status=\w+( code=\w+)?/)?.[0]),
	).toEqual([
		"status=failed code=timeout",
		"status=failed code=relay_unwritten",
		"status=failed code=session_quiescing",
		"status=failed code=internal",
	]);
	expect(
		logs.some(
			(line) =>
				line.startsWith("persona_compaction_resolved ") &&
				line.includes("evidence=barrier_answered") &&
				line.includes("context=above_line"),
		),
	).toBe(true);
	expect(logs.some((line) => line.startsWith("persona_preamble ") && line.includes("reason=compacted"))).toBe(false);
	expect(database!.core.metaGet(`compaction-unresolved:${KEY}`)).toBeUndefined();
});

test("an answered barrier over a context now below the line sends with the persona", async () => {
	class ShrinkingBarrierPort extends ContextUsagePort {
		override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
			const first = this.compactedAfterSends.length === 0;
			const result = await super.runCompaction(input);
			// The barrier's own run compacted the session.
			if (!first) this.percent = 3;
			return result;
		}
	}
	const port = new ShrinkingBarrierPort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	await heldByUnresolvedCompaction(
		port,
		logs,
		"held",
		{ status: "failed", code: "timeout", outcomeUnknown: true },
		{ status: "failed", code: "internal", answered: true },
	);
	await eventually(() => port.sends.length === 2 && manager!.state(KEY) === "idle", "held turn was not sent");
	expect(port.sends[1]).toMatchObject({ text: "held", systemPreamble: PERSONA });
	expect(port.compactedAfterSends).toEqual([1, 1]);
	expect(
		logs.some(
			(line) =>
				line.startsWith("persona_compaction_resolved ") &&
				line.includes("evidence=barrier_answered") &&
				line.includes("tokens=30000") &&
				!line.includes("context=above_line"),
		),
	).toBe(true);
	expect(logs.some((line) => line.startsWith("persona_preamble ") && line.includes("reason=compacted"))).toBe(true);
});

test("an unanswered barrier is never stacked, and after the bound of unresolved retries the turn moves to a fresh session with one notice", async () => {
	class StuckSessionPort extends ContextUsagePort {
		override async contextUsage(input?: { sessionId: string }): Promise<SessionContextUsage | undefined> {
			// Only the stuck session stays above the line; a fresh one is small.
			if (input && input.sessionId !== "session-e0") return { percent: 1, tokens: 10_000 };
			return await super.contextUsage(input);
		}
	}
	const port = new StuckSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	const holds: { reason: string; notice: string; message: string }[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), {
		...FAST_RETRY,
		onBindHold: ({ reason, notice, trigger }) => {
			holds.push({ reason, notice, message: trigger.message_id });
		},
	});
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	// The first run and its barrier both go unanswered by a host whose relay stays up.
	await heldByUnresolvedCompaction(
		port,
		logs,
		"held",
		{ status: "failed", code: "timeout", outcomeUnknown: true },
		{ status: "failed", outcomeUnknown: true },
	);
	await eventually(
		() => port.sends.length === 2 && manager!.state(KEY) === "idle",
		"the turn did not move to a fresh session",
	);
	// Two runs only: once the barrier went unanswered, retries just read the context.
	expect(port.compactedAfterSends).toEqual([1, 1]);
	expect(logs.filter((line) => line.startsWith("persona_compaction_held "))).toHaveLength(
		COMPACTION_UNRESOLVED_ATTEMPTS - 2,
	);
	expect(logs.filter((line) => line.startsWith("send_pre_send_requeue stage=prepare_context"))).toHaveLength(
		COMPACTION_UNRESOLVED_ATTEMPTS - 1,
	);
	expect(
		logs.filter(
			(line) =>
				line.startsWith("persona_compaction_escalated ") &&
				line.includes("session=session-e0") &&
				line.includes("nextEpoch=1") &&
				line.includes(`attempts=${COMPACTION_UNRESOLVED_ATTEMPTS}`),
		),
	).toHaveLength(1);
	// Never sent into the stuck session; the fresh session gets it with the persona.
	expect(port.sendAttempts.filter((attempt) => attempt.text === "held").map((attempt) => attempt.sessionId)).toEqual([
		"session-e1",
	]);
	expect(port.sends[1]).toMatchObject({ text: "held", sessionId: "session-e1", systemPreamble: PERSONA });
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ sessionId: "session-e1", epoch: 1 });
	expect(
		logs.some(
			(line) =>
				line.startsWith("retired_session_host ") &&
				line.includes("session=session-e0") &&
				line.includes("reason=compaction_unresolved"),
		),
	).toBe(true);
	expect(holds).toEqual([
		{ reason: COMPACTION_HOLD_ESCALATED, notice: expect.stringContaining("fresh session"), message: "m-held" },
	]);
	expect(database!.core.metaGet(`compaction-unresolved:${KEY}`)).toBeUndefined();
});

test("a barrier left unanswered before a gateway restart is not sent again by the recovered actor", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	await heldByUnresolvedCompaction(
		port,
		logs,
		"held",
		{ status: "failed", code: "timeout", outcomeUnknown: true },
		{ status: "failed", outcomeUnknown: true },
	);
	await eventually(() => port.compactedAfterSends.length === 2, "no barrier was run");
	await eventually(
		() => JSON.parse(database!.core.metaGet(`compaction-unresolved:${KEY}`) ?? "{}").barrier === true,
		"the unanswered barrier was not recorded as pending",
	);

	await manager!.stop();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		log: (line) => logs.push(line),
		...FAST_RETRY,
		onTurnStart: ({ trigger }) => ({ text: trigger.body, systemPreamble: PERSONA }),
	});
	const heldBefore = logs.filter((line) => line.startsWith("persona_compaction_held ")).length;
	await manager.recover();
	await eventually(
		() => logs.filter((line) => line.startsWith("persona_compaction_held ")).length > heldBefore,
		"the recovered actor did not hold on the pending barrier",
	);
	expect(port.compactedAfterSends).toEqual([1, 1]);
	expect(port.sends).toHaveLength(1);

	// The pending barrier lands: the context reads below the line and the turn goes with the persona.
	port.percent = 3;
	await eventually(() => port.sends.length === 2 && manager!.state(KEY) === "idle", "held turn was not sent");
	expect(port.sends[1]).toMatchObject({ text: "held", systemPreamble: PERSONA });
	expect(port.compactedAfterSends).toEqual([1, 1]);
	expect(database!.core.metaGet(`compaction-unresolved:${KEY}`)).toBeUndefined();
});

test("a barrier left pending when its host died starts over on the resumed host instead of counting toward escalation", async () => {
	class DyingBarrierPort extends ContextUsagePort {
		killed = false;
		override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
			const result = await super.liveness(input);
			// The requeue after the unanswered barrier still sees the host live; it dies
			// right after, so the next dispatch resumes the same session on a new host.
			if (!this.killed && this.compactedAfterSends.length === 2) {
				this.killed = true;
				await this.close(input);
			}
			return result;
		}
	}
	const port = new DyingBarrierPort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	const sessionId = database!.bindings.getSessionRecord(KEY)!.sessionId;
	await heldByUnresolvedCompaction(
		port,
		logs,
		"held",
		{ status: "failed", code: "timeout", outcomeUnknown: true },
		{ status: "failed", outcomeUnknown: true },
	);
	await eventually(() => port.sends.length === 2 && manager!.state(KEY) === "idle", "held turn was not sent");
	// One barrier on the resumed host proves its chain clear; the turn stays in the same session.
	expect(port.resumes.map((resume) => resume.sessionId)).toEqual([sessionId]);
	expect(port.compactedAfterSends).toEqual([1, 1, 1]);
	expect(port.sends[1]).toMatchObject({ text: "held", sessionId, systemPreamble: PERSONA });
	expect(
		logs.some((line) => line.startsWith("persona_compaction_reset ") && line.includes("reason=host_resumed")),
	).toBe(true);
	expect(logs.some((line) => line.startsWith("persona_compaction_escalated "))).toBe(false);
	expect(database!.core.metaGet(`compaction-unresolved:${KEY}`)).toBeUndefined();
});

test("a barrier that compacted sends with the persona even if the context still reads above the line", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	await heldByUnresolvedCompaction(
		port,
		logs,
		"held",
		{ status: "failed", code: "timeout", outcomeUnknown: true },
		{ status: "succeeded", answered: true },
	);
	await eventually(() => port.sends.length === 2 && manager!.state(KEY) === "idle", "held turn was not sent");
	expect(port.sends[1]).toMatchObject({ text: "held", systemPreamble: PERSONA });
	expect(logs.some((line) => line.startsWith("persona_preamble ") && line.includes("reason=compacted"))).toBe(true);
});

test("a compaction escalation notice whose hook failed is posted by recovery after a restart", async () => {
	class StuckSessionPort extends ContextUsagePort {
		override async contextUsage(input?: { sessionId: string }): Promise<SessionContextUsage | undefined> {
			if (input && input.sessionId !== "session-e0") return { percent: 1, tokens: 10_000 };
			return await super.contextUsage(input);
		}
	}
	const port = new StuckSessionPort({ onBind: (input) => `session-e${input.epoch}` });
	const logs: string[] = [];
	const holds: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), {
		...FAST_RETRY,
		onBindHold: () => {
			throw new Error("delivery hook down");
		},
	});
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	await heldByUnresolvedCompaction(
		port,
		logs,
		"held",
		{ status: "failed", code: "timeout", outcomeUnknown: true },
		{ status: "failed", outcomeUnknown: true },
	);
	await eventually(() => port.sends.length === 2 && manager!.state(KEY) === "idle", "held turn was not sent");
	expect(logs.some((line) => line.startsWith("persona_bind_hold_notice_failed "))).toBe(true);
	const intents = () =>
		database!.core.metaKeysInRange("compaction-escalation-notice:", "compaction-escalation-notice:\uffff");
	expect(intents()).toHaveLength(1);

	await manager!.stop();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		log: (line) => logs.push(line),
		onBindHold: ({ reason, trigger }) => {
			holds.push(`${reason}:${trigger.message_id}`);
		},
		onTurnStart: ({ trigger }) => ({ text: trigger.body, systemPreamble: PERSONA }),
	});
	await manager.recover();
	await eventually(() => holds.length === 1, "the notice was not replayed");
	expect(holds).toEqual([`${COMPACTION_HOLD_ESCALATED}:m-held`]);
	expect(intents()).toEqual([]);
	expect(port.sends).toHaveLength(2);
});

test("a compaction escalation notice has its own delivery id, apart from other hold notices for the trigger", () => {
	const ids = new Set(
		["host_capacity", UNRESOLVED_HOLD_ESCALATED, COMPACTION_HOLD_ESCALATED].map((reason) =>
			deterministicBindHoldDeliveryId(KEY, "m-1", reason),
		),
	);
	expect(ids.size).toBe(3);
});

test("a hold stored as a bare session id still holds that session until a barrier answers", async () => {
	const port = new ContextUsagePort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line), FAST_RETRY);
	port.percent = 5;
	expect(await sendTurn(port, "first")).toBe(PERSONA);
	database!.core.metaSet(`compaction-unresolved:${KEY}`, database!.bindings.getSessionRecord(KEY)!.sessionId);
	port.percent = COMPACTION_PERCENT + 5;
	// The barrier is answered (and compacts): the turn goes with the persona.
	expect(await sendTurn(port, "held")).toBe(PERSONA);
	expect(port.compactedAfterSends).toEqual([1]);
	expect(logs.some((line) => line.startsWith("persona_compaction ") && line.includes("after=unresolved"))).toBe(true);
	expect(database!.core.metaGet(`compaction-unresolved:${KEY}`)).toBeUndefined();
});

test("an unresolved compaction keeps holding the send after a gateway restart until the host answers", async () => {
	let releaseBarrier!: () => void;
	const barrier = new Promise<void>((resolve) => {
		releaseBarrier = resolve;
	});
	class BarrierPort extends ContextUsagePort {
		override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
			const first = this.compactedAfterSends.length === 0;
			const result = await super.runCompaction(input);
			if (!first) await barrier;
			return result;
		}
	}
	const port = new BarrierPort();
	const logs: string[] = [];
	await preambleHarness(port, { persona: () => PERSONA }, (line) => logs.push(line));
	await heldByUnresolvedCompaction(port, logs, "held", { status: "failed", code: "timeout", outcomeUnknown: true });

	// Restart while the host may still be compacting; the recovered actor cannot read the context.
	await manager!.stop();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		log: (line) => logs.push(line),
		onTurnStart: ({ trigger }) => ({ text: trigger.body, systemPreamble: PERSONA }),
	});
	port.nextUsageReads.push("undefined", "undefined");
	// Recovery dispatches the pending turn itself and then waits in the barrier run.
	const recovered = manager.recover();
	await eventually(() => port.compactedAfterSends.length === 2, "the recovered actor did not run a barrier compaction");
	await Bun.sleep(30);
	expect(port.sends).toHaveLength(0);
	expect(port.steers).toHaveLength(0);

	releaseBarrier();
	await recovered;
	await eventually(() => port.sends.length === 1 && manager!.state(KEY) === "idle", "held turn was not sent");
	expect(port.sends[0]).toMatchObject({ text: "held", systemPreamble: PERSONA });
	expect(database!.core.metaGet(`compaction-unresolved:${KEY}`)).toBeUndefined();
});

test("the unresolved-compaction hold is stored before the first run, so a gateway stopped mid-run comes back holding", async () => {
	let releaseCompaction!: () => void;
	const gate = new Promise<void>((resolve) => {
		releaseCompaction = resolve;
	});
	class GatedPort extends ContextUsagePort {
		override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
			const result = super.runCompaction(input);
			await gate;
			return await result;
		}
	}
	const port = new GatedPort();
	await preambleHarness(port, { persona: () => PERSONA });
	port.percent = COMPACTION_PERCENT + 1;
	enqueue("m-full", "lands after compaction");
	void manager!.notifyInbound(KEY);
	await eventually(() => port.compactedAfterSends.length === 1, "compaction did not start");
	// While the host is compacting, the durable hold already names the session;
	// a restarted gateway reads it (see the restart test) instead of sending.
	expect(JSON.parse(database!.core.metaGet(`compaction-unresolved:${KEY}`) ?? "null")).toEqual({
		sessionId: database!.bindings.getSessionRecord(KEY)?.sessionId,
		attempts: 0,
		barrier: false,
	});
	releaseCompaction();
	await eventually(() => port.sends.length === 1 && manager!.state(KEY) === "idle", "compacted send did not follow");
	expect(database!.core.metaGet(`compaction-unresolved:${KEY}`)).toBeUndefined();
});

test("messages arriving while the actor compacts wait for the compacted send instead of reaching the session", async () => {
	let releaseCompaction!: () => void;
	const compactionGate = new Promise<void>((resolve) => {
		releaseCompaction = resolve;
	});
	class GatedCompactionPort extends ContextUsagePort {
		override async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
			const result = super.runCompaction(input);
			await compactionGate;
			return await result;
		}
	}
	const port = new GatedCompactionPort();
	await preambleHarness(port, { persona: () => PERSONA });
	port.percent = COMPACTION_PERCENT + 1;
	enqueue("m-full", "lands after compaction");
	void manager!.notifyInbound(KEY);
	await eventually(() => port.compactedAfterSends.length === 1, "compaction did not start");
	enqueue("m-during", "arrives during compaction");
	void manager!.notifyInbound(KEY);
	await Bun.sleep(20);
	expect(port.sends).toHaveLength(0);
	expect(port.steers).toHaveLength(0);

	releaseCompaction();
	await eventually(
		() => port.sends.length + port.steers.length === 2 && manager!.state(KEY) === "idle",
		"queued messages did not follow the compacted send",
	);
	expect(port.sends[0]).toMatchObject({ text: "lands after compaction", systemPreamble: PERSONA });
	expect(port.compactedAfterSends).toEqual([0]);
});

test("status-settled predecessor frames cannot affect its reused relay's delayed successor", async () => {
	const port = new ScriptedSessionPort();
	const terminal: string[] = [];
	await harness(port, {
		terminal: (text) => {
			terminal.push(text);
		},
	});
	enqueue("status-predecessor", "first question");
	await manager!.notifyInbound(KEY);
	const first = port.sends[0]!;
	const tail = port.tailsOf(first.sessionId)[0]!;
	const emit = tail.emit.bind(tail);
	// The status/result path proves A terminal while its content/terminal never
	// arrives. Keep the same live relay so the successor truly reuses it.
	tail.emit = () => {};
	port.complete(first.opRef, "first status answer");
	await manager!.tick(KEY);
	await eventually(() => manager!.state(KEY) === "idle", "status predecessor did not settle");
	tail.emit = emit;
	let entered = () => {};
	let release = () => {};
	const started = new Promise<void>((resolve) => {
		entered = resolve;
	});
	const resume = new Promise<void>((resolve) => {
		release = resolve;
	});
	Object.defineProperty(port, "contextUsage", {
		value: async () => {
			entered();
			await resume;
			return undefined;
		},
	});
	enqueue("status-successor", "second question");
	const dispatch = manager!.notifyInbound(KEY);
	await started;
	port.emitAssistant(first.sessionId, "late first answer", "old-event", first.opRef);
	port.completeWithoutAnswerFrame(first.opRef, "first status answer");
	release();
	await dispatch;
	await Bun.sleep(10);
	const second = port.sends[1]!;
	expect(port.tailsOf(first.sessionId)[0]).toBe(tail);
	expect(database!.inbox.turnRow(second.opRef)!.turn_state).toBe("accepted");
	expect(terminal).toHaveLength(1);
	port.complete(second.opRef, "second answer");
	await eventually(() => manager!.state(KEY) === "idle", "successor did not finish");
	expect(terminal).toEqual(["first status answer", "second answer"]);
});

async function agentObserverFixture() {
	let now = 10_000;
	const logs: string[] = [];
	const noticeTimers = new Set<() => void>();
	const port = new ScriptedSessionPort();
	await harness(port, {}, (line) => logs.push(line), {
		now: () => now,
		maxLiveHosts: 1,
		hostIdleRetireMs: AGENT_RUN_MAX_MS + 1,
		setTimeout: (work, delay) => {
			if (delay === 3_000) {
				noticeTimers.add(work);
				return work;
			}
			return setTimeout(work, delay);
		},
		clearTimeout: (timer) => {
			if (typeof timer === "function") noticeTimers.delete(timer as () => void);
			else clearTimeout(timer as ReturnType<typeof setTimeout>);
		},
	});
	enqueue("observer-seed", "start background work");
	await manager!.notifyInbound(KEY);
	const send = port.sends[0]!;
	port.complete(send.opRef, "working");
	await eventually(() => manager!.state(KEY) === "idle", "seed did not settle");
	port.setActivity(send.sessionId, "idle", now);
	database!.transaction((tx) => database!.bindings.touch(tx, KEY, JSON.stringify(ORIGIN)));
	const end = () => {
		const tail = port.tailsOf(send.sessionId)[0]!;
		tail.emit({ kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false });
		tail.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	};
	return {
		port,
		send,
		logs,
		end,
		noticeTimers,
		advance: (ms: number) => {
			now += ms;
		},
		sweep: async () => await manager!.sweepIdleHosts(now),
		fireNotice: () => {
			const work = [...noticeTimers];
			noticeTimers.clear();
			for (const run of work) run();
		},
	};
}

test("a host that still owes a yield's continuation report is never retired as idle (#993)", async () => {
	const f = await agentObserverFixture();
	database!.core.metaSet(`agent_run_owed:${KEY}`, JSON.stringify([f.send.sessionId, 0, f.send.opRef]));
	f.advance(AGENT_RUN_MAX_MS + 10 * MINUTE);
	await f.sweep();
	expect(f.logs.some((line) => line.startsWith("persona_host_retired "))).toBe(false);
	database!.core.metaDelete(`agent_run_owed:${KEY}`);
	f.advance(MINUTE);
	await f.sweep();
	expect(f.logs.some((line) => line.startsWith("persona_host_retired "))).toBe(true);
});

test("a host that exits with an owed report reports it, consuming the debt (#993)", async () => {
	const f = await agentObserverFixture();
	database!.core.metaSet(`agent_run_owed:${KEY}`, JSON.stringify([f.send.sessionId, 0, f.send.opRef]));
	// The host exits; the continuation may have written its answer to the saved history first.
	f.port.setSessionState(f.send.sessionId, { live: false });
	await f.sweep();
	expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeUndefined();
	expect(
		f.logs.some((line) => line.startsWith("agent_run_notice_enqueued ") && line.includes("reason=host_gone")),
	).toBe(true);
});

test("an owed marker whose trigger was pruned does not hold back agent-run reports (#993)", async () => {
	const f = await agentObserverFixture();
	// Retention removed the long-settled yielded trigger; its marker survived.
	database!.core.metaSet(`agent_run_owed:${KEY}`, JSON.stringify([f.send.sessionId, 0, "gw-p-pruned"]));
	f.end();
	await eventually(() => f.noticeTimers.size === 1, "notice debounce was not armed");
	f.fireNotice();
	await eventually(
		() => f.logs.some((line) => line.startsWith("agent_run_notice_enqueued ")),
		"the report was held back by a pruned trigger",
	);
	expect(f.logs.some((line) => line.includes("reason=yield_unsettled"))).toBe(false);
	expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeUndefined();
});

test("an agent-run report waits for an unsettled yielded turn, then consumes its debt (#993)", async () => {
	const f = await agentObserverFixture();
	enqueue("yielded-turn", "continue the work");
	await manager!.notifyInbound(KEY);
	const yielded = f.port.sends[1]!;
	// A yield was classified for this turn, but its settlement has not committed.
	database!.core.metaSet(`agent_run_owed:${KEY}`, JSON.stringify([yielded.sessionId, 0, yielded.opRef]));
	f.end();
	await eventually(() => f.noticeTimers.size === 1, "notice debounce was not armed");
	f.fireNotice();
	await eventually(
		() => f.logs.some((line) => line.includes("agent_run_notice_deferred") && line.includes("reason=yield_unsettled")),
		"the report did not wait for the yielded turn",
	);
	expect(f.logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(false);
	f.port.complete(yielded.opRef, "");
	await eventually(() => database!.inbox.turnRow(yielded.opRef)?.turn_state === "done", "yielded turn did not settle");
	await f.sweep();
	await eventually(
		() => f.logs.some((line) => line.startsWith("agent_run_notice_enqueued ")),
		"the deferred report was not enqueued",
	);
	expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeUndefined();
});

for (const [outcome, owed] of [
	["terminated", false],
	["already_gone", false],
	["terminated", true],
] as const)
	test(`confirmed stalled-host exit (${outcome}) closes an active observer before unavailable post-stop probes${owed ? ", settling an owed yield report (#993)" : ""}`, async () => {
		const f = await agentObserverFixture();
		const active = manager!;
		enqueue("joined-turn", "continue the work");
		await active.notifyInbound(KEY);
		const joined = f.port.sends[1]!;
		const tail = f.port.tailsOf(joined.sessionId)[0]!;
		expect(joined.sessionId).toBe(f.send.sessionId);
		f.end();
		await eventually(() => f.noticeTimers.size === 1, "notice debounce was not armed");
		const queuedDebounce = [...f.noticeTimers][0]!;
		tail.emit({ kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false });
		await active.reconcile(KEY);
		f.port.setActivity(joined.sessionId, "tool", 10_000);
		f.port.emitStall(joined.sessionId);
		await active.reconcile(KEY);
		f.advance(STALLED_TURN_TERMINAL_TIMEOUT_MS);
		let exited = false;
		let releases = 0;
		const hostFreed = active.hostFreed.bind(active);
		active.hostFreed = () => {
			expect(
				f.logs.some((line) => line.includes("agent_run_observer_closed") && line.includes("reason=host_terminated")),
			).toBe(true);
			releases++;
			hostFreed();
		};
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (exited) throw new Error("post-stop status unavailable");
			return await status(input);
		};
		f.port.terminateHost = async (input) => {
			expect(await input.shouldTerminate?.()).toBe(true);
			exited = true;
			// Receipt occurs inside the cutoff mailbox entry; its lifecycle callback
			// runs later, after confirmed-exit cleanup and the failed status read.
			tail.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
			f.port.hostJobs.set(joined.sessionId, new Error("post-stop jobs unavailable"));
			f.port.liveness = async () => {
				throw new Error("post-stop liveness unavailable");
			};
			return outcome === "terminated" ? { outcome, pid: 40_001 } : { outcome };
		};
		let attaches = 0;
		const attach = f.port.attachTail.bind(f.port);
		f.port.attachTail = async (input) => {
			attaches++;
			return await attach(input);
		};
		// An earlier yield still owes its continuation's report when the gateway cuts the host off:
		// the cutoff reports it rather than dropping it.
		if (owed) database!.core.metaSet(`agent_run_owed:${KEY}`, JSON.stringify([f.send.sessionId, 0, f.send.opRef]));
		await active.tick(KEY);
		await active.reconcile(KEY);
		expect(exited).toBe(true);
		if (owed) {
			expect(database!.core.metaGet(`agent_run_owed:${KEY}`)).toBeUndefined();
			expect(f.logs.some((line) => /^agent_run_notice_(enqueued|coalesced) .*reason=gateway_exit/.test(line))).toBe(
				true,
			);
			// The rest covers the observer's own debounce, which reports nothing.
			return;
		}
		expect(f.logs.some((line) => line.startsWith("stalled_turn_post_stop_status_unavailable "))).toBe(true);
		expect(database!.inbox.turnRow(joined.opRef)).toMatchObject({
			turn_state: "done",
			terminal_delivery_id: JSON.stringify({ none: "turn_failed" }),
		});
		expect(releases).toBe(1);
		expect(f.noticeTimers.size).toBe(0);
		queuedDebounce();
		await active.reconcile(KEY);
		await tail.close();
		await f.sweep();
		expect(attaches).toBe(0);
		expect(f.port.tailsOf(joined.sessionId)).toHaveLength(0);
		expect(f.logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(0);
		expect(database!.inbox.hasPendingAgentRunNotice(KEY)).toBe(false);
		expect(f.port.sends).toHaveLength(2);
		expect(f.port.steers).toHaveLength(0);
		expect(releases).toBe(1);
	});

for (const guard of ["notice", "sweep"] as const)
	test(`${guard} rejects an observer on a terminating host with unavailable probes`, async () => {
		const f = await agentObserverFixture();
		const active = manager!;
		enqueue("terminating-joined-turn", "continue working");
		await active.notifyInbound(KEY);
		const joined = f.port.sends[1]!;
		const tail = f.port.tailsOf(joined.sessionId)[0]!;
		tail.emit({ kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false });
		await active.reconcile(KEY);
		f.port.setActivity(joined.sessionId, "tool", 10_000);
		f.port.emitStall(joined.sessionId);
		await active.reconcile(KEY);
		f.advance(STALLED_TURN_TERMINAL_TIMEOUT_MS);
		let stopping = false;
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (stopping) throw new Error("shutdown status unavailable");
			return await status(input);
		};
		f.port.terminateHost = async (input) => {
			expect(await input.shouldTerminate?.()).toBe(true);
			stopping = true;
			tail.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
			f.port.hostJobs.set(joined.sessionId, new Error("shutdown jobs unavailable"));
			f.port.liveness = async () => {
				throw new Error("shutdown liveness unavailable");
			};
			return { outcome: "terminating", pid: 40_001 };
		};
		await active.tick(KEY);
		await active.reconcile(KEY);
		expect(f.noticeTimers.size).toBe(1);
		let attaches = 0;
		const attach = f.port.attachTail.bind(f.port);
		f.port.attachTail = async (input) => {
			attaches++;
			return await attach(input);
		};
		if (guard === "notice") {
			f.fireNotice();
			await active.reconcile(KEY);
		} else await tail.close();
		await f.sweep();
		expect(
			f.logs.some((line) => line.includes("agent_run_observer_closed") && line.includes("reason=host_terminated")),
		).toBe(true);
		expect(attaches).toBe(0);
		expect(f.noticeTimers.size).toBe(0);
		expect(database!.inbox.hasPendingAgentRunNotice(KEY)).toBe(false);
		expect(f.logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(false);
		expect(active.liveHostCount()).toBe(1);
		expect(f.port.sends).toHaveLength(2);
	});

test("every settled turn retains its relay through grace even without running jobs", async () => {
	const f = await agentObserverFixture();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(1);
	f.advance(AGENT_RUN_GRACE_MS - 1);
	await f.sweep();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(1);
	f.advance(1);
	await f.sweep();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(0);
	expect(
		f.logs.some((line) => line.includes("agent_run_observer_closed") && line.includes("reason=grace_expired")),
	).toBe(true);
});

test("observer with background jobs protects an otherwise idle host against capacity retirement", async () => {
	const f = await agentObserverFixture();
	f.port.hostJobs.set(f.send.sessionId, [{ id: "async-job", type: "task", label: "background work" }]);
	const other = "loopback/loopback/other-persona";
	database!.transaction((tx) =>
		database!.inbox.enqueue(tx, {
			messageId: "other-host",
			originKey: other,
			originRefJson: JSON.stringify({ ...ORIGIN, conversationId: "other-persona" }),
			body: "new work",
		}),
	);
	await manager!.notifyInbound(other);
	expect(f.port.binds).toHaveLength(1);
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(1);
	expect(f.logs.some((line) => line.startsWith("persona_host_retired "))).toBe(false);
});

test("pending notice decision prevents grace retirement until its debounce finishes", async () => {
	const f = await agentObserverFixture();
	f.end();
	await eventually(() => f.noticeTimers.size === 1, "autonomous end did not schedule notice");
	f.advance(AGENT_RUN_GRACE_MS);
	await f.sweep();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(1);
	f.fireNotice();
	await eventually(() => f.port.sends.length === 2, "notice did not dispatch");
	expect(f.port.sends[1]!.text).toContain("[Gateway notice]");
});

test("running jobs and unavailable reports extend grace only up to the six-hour cap", async () => {
	const f = await agentObserverFixture();
	f.port.hostJobs.set(f.send.sessionId, [{ id: "async", type: "task", label: "background work" }]);
	f.advance(AGENT_RUN_GRACE_MS * 2);
	await f.sweep();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(1);
	f.port.hostJobs.set(f.send.sessionId, new Error("jobs unavailable"));
	f.advance(AGENT_RUN_GRACE_MS * 2);
	await f.sweep();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(1);
	f.advance(AGENT_RUN_MAX_MS);
	await f.sweep();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(0);
});

test("capacity-evicted observer warns and sweep reattaches within grace", async () => {
	const f = await agentObserverFixture();
	await f.port.tailsOf(f.send.sessionId)[0]!.close();
	expect(f.logs.some((line) => line.startsWith("agent_run_observer_lost "))).toBe(true);
	await f.sweep();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(1);
	expect(f.logs.some((line) => line.includes("agent_run_observer_open") && line.includes("reason=reattach"))).toBe(
		true,
	);
});

test("an autonomous run starting with no jobs retains observation past grace and ends in one notice", async () => {
	const f = await agentObserverFixture();
	f.port
		.tailsOf(f.send.sessionId)[0]!
		.emit({ kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false });
	// Drain the tail's serialized callback before evaluating expiry; even a stale
	// idle liveness report must not override an observed unfinished autonomous run.
	await Bun.sleep(10);
	f.advance(AGENT_RUN_GRACE_MS * 2);
	await f.sweep();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(1);
	expect(f.logs.some((line) => line.startsWith("agent_run_observer_closed "))).toBe(false);
	f.end();
	await eventually(() => f.noticeTimers.size === 1, "no completion notice timer");
	f.fireNotice();
	await eventually(() => f.port.sends.length === 2, "no gateway notice turn");
	expect(f.logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(1);
});

test("an active autonomous observer lost across its terminal infers completion from idle liveness", async () => {
	const f = await agentObserverFixture();
	const tail = f.port.tailsOf(f.send.sessionId)[0]!;
	tail.emit({ kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false });
	await Bun.sleep(10);
	await tail.close();
	f.port.setActivity(f.send.sessionId, "idle");
	await f.sweep();
	expect(f.noticeTimers.size).toBe(1);
	f.fireNotice();
	await eventually(() => f.port.sends.length === 2, "lost terminal did not produce a notice");
	expect(f.logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(1);
});

test("a start missed during observer loss is inferred from working liveness without a gateway owner", async () => {
	const f = await agentObserverFixture();
	await f.port.tailsOf(f.send.sessionId)[0]!.close();
	f.port.setActivity(f.send.sessionId, "working");
	await f.sweep();
	const recovered = f.port.tailsOf(f.send.sessionId)[0]!;
	expect(recovered.running).toBe(false);
	f.port.setActivity(f.send.sessionId, "idle");
	recovered.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(() => f.noticeTimers.size === 1, "inferred start did not attribute the end");
	f.fireNotice();
	await eventually(() => f.port.sends.length === 2, "inferred run produced no notice");
	expect(f.logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(1);
});

test("notice enqueue refusal retains its batch for retry", async () => {
	const f = await agentObserverFixture();
	const enqueue = database!.inbox.enqueue.bind(database!.inbox);
	database!.inbox.enqueue = () => false;
	f.end();
	await eventually(() => f.noticeTimers.size === 1, "no notice timer");
	f.fireNotice();
	await eventually(() => f.logs.some((line) => line.includes("reason=notice_failed")), "refusal was not reported");
	expect(f.logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(false);
	database!.inbox.enqueue = enqueue;
	await f.sweep();
	await eventually(() => f.port.sends.length === 2, "failed notice was not retried");
	expect(f.logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(1);
});

test("persistent notice enqueue refusal cannot retain observer or retirement guards past the hard cap", async () => {
	const f = await agentObserverFixture();
	f.port.liveness = async () => {
		throw new Error("liveness temporarily unavailable");
	};
	const enqueueNotice = database!.inbox.enqueue.bind(database!.inbox);
	database!.inbox.enqueue = () => false;
	f.end();
	await eventually(() => f.noticeTimers.size === 1, "no notice timer");
	f.fireNotice();
	await eventually(
		() => f.logs.some((line) => line.includes("reason=notice_failed")),
		"timer refusal was not reported",
	);
	f.advance(AGENT_RUN_GRACE_MS);
	await f.sweep();
	expect(f.logs.filter((line) => line.startsWith("agent_run_notice_failed "))).toHaveLength(1);
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(1);
	f.advance(AGENT_RUN_MAX_MS);
	await f.sweep();
	expect(f.logs.filter((line) => line.startsWith("agent_run_notice_failed "))).toHaveLength(2);
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(0);
	expect(f.noticeTimers.size).toBe(0);
	expect(
		f.logs.some((line) => line.startsWith("agent_run_observer_closed ") && line.includes("reason=grace_expired")),
	).toBe(true);
	database!.inbox.enqueue = enqueueNotice;
	// A completed but undeliverable notice must no longer hold host admission.
	database!.transaction((tx) =>
		database!.inbox.enqueue(tx, {
			messageId: "after-refusal",
			originKey: "loopback/loopback/after-refusal",
			originRefJson: JSON.stringify({ ...ORIGIN, conversationId: "after-refusal" }),
			body: "new origin",
		}),
	);
	await manager!.notifyInbound("loopback/loopback/after-refusal");
	expect(f.port.sends).toHaveLength(2);
	expect(f.port.closes.some((close) => close.sessionId === f.send.sessionId)).toBe(true);
});

test("working or unavailable liveness extends observation without running jobs", async () => {
	const f = await agentObserverFixture();
	f.port.setActivity(f.send.sessionId, "working");
	f.advance(AGENT_RUN_GRACE_MS * 2);
	await f.sweep();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(1);
	f.port.liveness = async () => {
		throw new Error("liveness unavailable");
	};
	f.advance(AGENT_RUN_GRACE_MS * 2);
	await f.sweep();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(1);
	f.advance(AGENT_RUN_MAX_MS);
	await f.sweep();
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(0);
});

test("reset cancels a pending notice and closes the observer", async () => {
	const f = await agentObserverFixture();
	f.end();
	await eventually(() => f.noticeTimers.size === 1, "no notice timer");
	await manager!.reset(KEY, JSON.stringify(ORIGIN));
	expect(f.noticeTimers.size).toBe(0);
	expect(f.port.tailsOf(f.send.sessionId)).toHaveLength(0);
	expect(f.logs.some((line) => line.includes("agent_run_observer_closed") && line.includes("reason=reset"))).toBe(true);
});

test("external epoch rotation fences the observer before it can enqueue a notice", async () => {
	const f = await agentObserverFixture();
	f.end();
	await eventually(() => f.noticeTimers.size === 1, "no notice timer");
	database!.transaction((tx) => database!.bindings.rotateEpoch(tx, KEY));
	f.fireNotice();
	await eventually(() => f.port.tailsOf(f.send.sessionId).length === 0, "rotated observer did not close");
	expect(f.logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(false);
});

test("a notice during a gateway turn queues for the next turn with gateway framing, not a steer", async () => {
	const f = await agentObserverFixture();
	enqueue("platform-successor", "current user question");
	await manager!.notifyInbound(KEY);
	const human = f.port.sends[1]!;
	f.end();
	await eventually(() => f.noticeTimers.size === 1, "no notice timer");
	f.fireNotice();
	await eventually(
		() => f.logs.some((line) => line.startsWith("agent_run_notice_enqueued ")),
		"notice was not enqueued",
	);
	await Bun.sleep(20);
	expect(f.port.steers).toHaveLength(0);
	expect(database!.inbox.pendingOldest(KEY)).toMatchObject({ source: "lane_report", turn_state: null });
	expect(f.logs.some((line) => line.startsWith("steer_delivered "))).toBe(false);
	enqueue("platform-followup", "follow up");
	await manager!.notifyInbound(KEY);
	await eventually(() => f.port.steers.length === 1, "follow-up was not steered");
	expect(f.port.steers[0]!.text).toContain("follow up");
	expect(database!.inbox.pendingOldest(KEY)).toMatchObject({ source: "lane_report", turn_state: null });
	f.port.complete(human.opRef, "the current answer");
	await eventually(() => f.port.sends.length === 3, "queued notice did not run as the next turn");
	expect(f.port.sends[2]!.text).toContain("[Gateway notice]");
	expect(f.port.sends[2]!.text).not.toContain("Internal lane report");
	f.port.complete(f.port.sends[2]!.opRef, "[SILENT]");
	await eventually(() => manager!.state(KEY) === "idle", "notice turn did not settle");
	expect(f.port.steers).toHaveLength(1);
});

test("model selection cache distinguishes a preset object from its colliding string rendering on the next turn", async () => {
	const port = new ScriptedSessionPort();
	const hooks: { effectiveModel?: string } = {};
	await harness(port, hooks);
	await manager!.runModelCommand(KEY, async (apply) => await apply({ preset: "foo" }, () => {}));
	const sessionId = port.models[0]!.sessionId;
	hooks.effectiveModel = "preset:foo";
	enqueue("colliding-string-turn", "send with the string model");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "the inherited session did not send its turn");
	expect(port.models.filter((model) => model.sessionId === sessionId).map((model) => model.selection)).toEqual([
		{ preset: "foo" },
		"preset:foo",
	]);
});

const PERMANENT_MODEL_REFUSAL = {
	code: "usage",
	category: "usage",
	message: "The command arguments are invalid.",
	retryability: "no",
	outcomeCertainty: "not-applied",
	references: [],
};

/** A port whose live model control answers the selections in `answers` with the given failure. */
class ModelAnswerPort extends ScriptedSessionPort {
	readonly answers = new Map<string, Error>();

	override async setModel(input: Parameters<ScriptedSessionPort["setModel"]>[0]) {
		const failure = typeof input.selection === "string" ? this.answers.get(input.selection) : undefined;
		if (failure) throw failure;
		return await super.setModel(input);
	}
}

/** Binds the origin on `provider/a` through one completed turn, so the live model is cached. */
async function modelCachedOnFirstTurn(): Promise<{ port: ModelAnswerPort; hooks: { effectiveModel?: string } }> {
	const port = new ModelAnswerPort();
	const hooks: { effectiveModel?: string } = { effectiveModel: "provider/a" };
	await harness(port, hooks);
	enqueue("model-cache-first", "first");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "the first turn did not send");
	port.complete(port.sends[0]!.opRef, "first reply");
	await eventually(() => manager!.state(KEY) === "idle", "the first turn did not settle");
	return { port, hooks };
}

async function nextTurnModels(port: ModelAnswerPort, messageId: string): Promise<unknown[]> {
	const before = port.sends.length;
	enqueue(messageId, "next");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === before + 1, "the next turn did not send");
	return port.models.map((model) => model.selection);
}

test("a permanent /model refusal is returned, records nothing, and leaves the cached live model in place", async () => {
	const { port } = await modelCachedOnFirstTurn();
	port.answers.set(
		"provider/bad",
		new GjcCliError("gjc sdk model.set reported failure", 0, "", PERMANENT_MODEL_REFUSAL),
	);
	let commits = 0;
	const result = await manager!.runModelCommand(KEY, async (apply) => await apply("provider/bad", () => commits++));
	expect(result).toEqual({ kind: "refused", code: "usage" });
	expect(commits).toBe(0);
	// gjc applied nothing, so the cached `provider/a` is still the live model and is not re-sent.
	expect(await nextTurnModels(port, "after-refusal")).toEqual(["provider/a"]);
});

test("a retryable not-applied answer is a failure, not a refusal the owner is told about", async () => {
	const { port } = await modelCachedOnFirstTurn();
	port.answers.set(
		"provider/busy",
		new GjcCliError("gjc sdk model.set reported failure", 0, "", {
			...PERMANENT_MODEL_REFUSAL,
			code: "busy",
			retryability: "yes",
		}),
	);
	let commits = 0;
	await expect(
		manager!.runModelCommand(KEY, async (apply) => await apply("provider/busy", () => commits++)),
	).rejects.toThrow("model.set reported failure");
	expect(commits).toBe(0);
});

test("an uncertain /model failure drops the applied-model cache so the next turn re-applies the stored model", async () => {
	const { port } = await modelCachedOnFirstTurn();
	port.answers.set(
		"provider/b",
		new GjcCliError("gjc sdk model.set reply lost", 0, "", {
			code: "operation_failed",
			outcomeCertainty: "unknown",
		}),
	);
	let commits = 0;
	await expect(
		manager!.runModelCommand(KEY, async (apply) => await apply("provider/b", () => commits++)),
	).rejects.toThrow("model.set reply lost");
	expect(commits).toBe(0);
	expect(await nextTurnModels(port, "after-uncertain")).toEqual(["provider/a", "provider/a"]);
});

test("a /model whose record fails after gjc applied it re-applies the stored model on the next turn", async () => {
	const { port } = await modelCachedOnFirstTurn();
	await expect(
		manager!.runModelCommand(
			KEY,
			async (apply) =>
				await apply("provider/c", () => {
					throw new Error("database is locked");
				}),
		),
	).rejects.toThrow("database is locked");
	expect(await nextTurnModels(port, "after-commit-failure")).toEqual(["provider/a", "provider/c", "provider/a"]);
});

test("a failing resumed turn is not reported as a failure of the /model that resumed it", async () => {
	// The resumed turn is refused again and its tail cleanup throws: that is the
	// turn's failure, logged by the actor, never the answer to `/model`.
	class RefusingAgainPort extends ModelNotSelectedPort {
		override async setModel(input: Parameters<ScriptedSessionPort["setModel"]>[0]) {
			const receipt = await super.setModel(input);
			this.repaired = false;
			return receipt;
		}
	}
	const port = new RefusingAgainPort();
	const attach = port.attachTail.bind(port);
	let tails = 0;
	port.attachTail = async (input) => {
		const tail = await attach(input);
		const close = tail.close.bind(tail);
		const ordinal = ++tails;
		tail.close = async () => {
			if (ordinal === 2) throw new Error("resumed tail close failed");
			await close();
		};
		return tail;
	};
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));
	enqueue("refused-then-resume-fails", "resume me");
	await manager!.notifyInbound(KEY);
	expect(port.sendAttempts).toHaveLength(1);
	let commits = 0;
	const result = await manager!.runModelCommand(KEY, async (apply) => await apply("provider/model", () => commits++));
	expect(result).toEqual({ kind: "applied" });
	expect(commits).toBe(1);
	await eventually(
		() =>
			logs.some((line) => line.includes("persona model resume failed") && line.includes("resumed tail close failed")),
		"the resumed turn failure was not logged by the actor",
	);
	expect(port.sendAttempts).toHaveLength(2);
});

test("an uncertain turn-preflight model failure drops the cache so a default reverted before the retry is re-applied", async () => {
	const { port, hooks } = await modelCachedOnFirstTurn();
	port.answers.set(
		"provider/b",
		new GjcCliError("gjc sdk model.set reply lost", 0, "", { code: "operation_failed", outcomeCertainty: "unknown" }),
	);
	hooks.effectiveModel = "provider/b";
	enqueue("preflight-uncertain", "second");
	await manager!.notifyInbound(KEY);
	expect(port.sends).toHaveLength(1);
	// The default goes back to A before the retry; B may be live, so A must be sent again.
	hooks.effectiveModel = "provider/a";
	// The pre-send failure schedules its own retry after the 2 s backoff.
	await Bun.sleep(2_100);
	await eventually(() => port.sends.length === 2, "the retried turn did not send");
	expect(port.models.map((model) => model.selection)).toEqual(["provider/a", "provider/a"]);
});

test("/model on a bound session the broker no longer hosts is answered without rebinding or recording", async () => {
	class DisownedIdlePort extends ScriptedSessionPort {
		readonly goneSessions = new Set<string>();

		override async setModel(input: Parameters<ScriptedSessionPort["setModel"]>[0]) {
			if (this.goneSessions.has(input.sessionId))
				throw new GjcCliError("gjc sdk model.set reported failure", 0, "", { code: "endpoint_stale" });
			return await super.setModel(input);
		}
	}
	const port = new DisownedIdlePort({ onBind: (input) => `session-e${input.epoch}` });
	await harness(port, {});
	expect(await manager!.runModelCommand(KEY, async (apply) => await apply("provider/a", () => {}))).toEqual({
		kind: "applied",
	});
	port.goneSessions.add("session-e0");
	const binds = port.binds.length;

	let commits = 0;
	expect(await manager!.runModelCommand(KEY, async (apply) => await apply("provider/b", () => commits++))).toEqual({
		kind: "unavailable",
		code: "session_unavailable",
	});
	expect(commits).toBe(0);
	// Rebinding is left to the turn path and its fences: no epoch rotation and no new session here.
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: "session-e0" });
	expect(port.binds).toHaveLength(binds);
});

test("/model on a refusal-paused origin whose session is gone answers unavailable and leaves the pause and pending trigger for /new", async () => {
	class GoneAfterRefusalPort extends ModelNotSelectedPort {
		gone = false;

		override async setModel(input: Parameters<ScriptedSessionPort["setModel"]>[0]) {
			if (this.gone) throw new GjcCliError("gjc sdk model.set reported failure", 0, "", { code: "endpoint_stale" });
			return await super.setModel(input);
		}
	}
	const port = new GoneAfterRefusalPort();
	await harness(port, {});
	enqueue("paused-then-gone", "waits for a model");
	await manager!.notifyInbound(KEY);
	expect(port.sendAttempts).toHaveLength(1);
	port.gone = true;
	let commits = 0;
	expect(await manager!.runModelCommand(KEY, async (apply) => await apply("provider/model", () => commits++))).toEqual({
		kind: "unavailable",
		code: "session_unavailable",
	});
	expect(commits).toBe(0);
	expect(database!.bindings.getSessionRecord(KEY)).toMatchObject({ epoch: 0, sessionId: "session-e0" });
	// Still paused: the trigger stays pending and no new prompt is attempted until /new or a successful /model.
	enqueue("after-gone-model", "also waits");
	await manager!.notifyInbound(KEY);
	expect(database!.inbox.pendingOldest(KEY)?.message_id).toBe("paused-then-gone");
	expect(port.sendAttempts).toHaveLength(1);
});

test("preset transient model.set failures still retry instead of terminating immediately", async () => {
	const preset = { preset: "my-preset" };
	class PresetTransientFailurePort extends ScriptedSessionPort {
		modelAttempts = 0;

		constructor() {
			super({
				onBind: (input) => `model-session-${input.epoch}`,
				onSend: (input, scripted) => scripted.complete(input.opRef, "model recovered"),
			});
		}

		override async setModel(
			input: Parameters<ScriptedSessionPort["setModel"]>[0],
		): Promise<{ readonly changed: boolean }> {
			this.modelAttempts++;
			if (this.modelAttempts === 1) {
				// First attempt: transient session_unavailable error
				throw new GjcCliError("gjc sdk model.set reported failure: session unavailable", 0, "", {
					code: "session_unavailable",
					message: "The session is not available.",
				});
			}
			if (this.modelAttempts === 2) {
				// Second attempt: timeout (also transient)
				throw new GjcCliError("gjc sdk model.set reported failure: timeout", 0, "", {
					code: "deadline_exceeded",
					message: "The operation timed out.",
				});
			}
			// Third attempt: success
			return await super.setModel(input);
		}
	}

	const port = new PresetTransientFailurePort();
	const notices: string[] = [];
	const timers: Array<{ readonly work: () => void; readonly delayMs: number }> = [];
	await harness(
		port,
		{
			effectiveModel: preset,
			failureError: (error) => notices.push(formatFailureNotice(error)),
		},
		undefined,
		{
			setTimeout: (work, delayMs) => {
				const timer = { work, delayMs };
				timers.push(timer);
				return timer;
			},
			clearTimeout: () => {},
		},
	);

	enqueue("preset-transient", "use my preset with transient errors");
	await manager!.notifyInbound(KEY);

	// Retry after first transient failure
	timers[0]!.work();
	await eventually(() => port.modelAttempts >= 2, "model.set did not retry after transient error");

	// Retry after second transient failure
	timers[1]!.work();
	await eventually(() => port.sends.length === 1, "message did not send after transient retries succeeded");

	expect(port.modelAttempts).toBe(3);
	expect(port.sends.map((send) => send.text)).toEqual(["use my preset with transient errors"]);
	// No failure notices since all transient failures retried successfully
	expect(notices).toHaveLength(0);
	await eventually(
		() => database!.inbox.turnRow(port.sends[0]!.opRef)?.turn_state === "done",
		"the message did not finish after transient retries",
	);
});

for (const errorCode of ["invalid_preset", "invalid_model", "internal"] as const) {
	test(`preset model failure with ${errorCode} code ends after MAX_PRESET_FAILURE_ATTEMPTS with one notice`, async () => {
		const preset = { preset: `preset-${errorCode}` };
		class PresetFailurePort extends ScriptedSessionPort {
			modelAttempts = 0;

			constructor() {
				super({
					onBind: (input) => `model-session-${input.epoch}`,
					onSend: (input, scripted) => scripted.complete(input.opRef, "send succeeded"),
				});
			}

			override async setModel(
				input: Parameters<ScriptedSessionPort["setModel"]>[0],
			): Promise<{ readonly changed: boolean }> {
				this.modelAttempts++;
				// Simulate a non-transient preset failure
				throw new GjcCliError(`gjc sdk model.set reported failure: ${errorCode}`, 0, "", {
					code: errorCode,
					message: `The preset could not be applied: ${errorCode}.`,
				});
			}
		}

		const port = new PresetFailurePort();
		const notices: string[] = [];
		const logs: string[] = [];
		const timers: Array<{ readonly work: () => void; readonly delayMs: number }> = [];
		let failureCalled = false;
		await harness(
			port,
			{
				effectiveModel: preset,
				failureError: (error) => {
					failureCalled = true;
					notices.push(formatFailureNotice(error));
				},
			},
			(line) => logs.push(line),
			{
				setTimeout: (work, delayMs) => {
					const timer = { work, delayMs };
					timers.push(timer);
					return timer;
				},
				clearTimeout: () => {},
			},
		);

		enqueue(`preset-${errorCode}`, `use preset with ${errorCode}`);
		await manager!.notifyInbound(KEY);
		const opRef = latestOpRef;

		// Trigger retries by running timers
		for (let i = 0; i < 2 && timers.length > 0; i++) {
			const timer = timers.pop()!;
			timer.work();
			await manager!.notifyInbound(KEY);
		}

		// Verify exactly MAX_PRESET_FAILURE_ATTEMPTS (3) model attempts
		expect(port.modelAttempts).toBe(3);
		// Verify no additional timers are scheduled (turn is settled, no more retries)
		expect(timers).toHaveLength(0);
		// Verify failure callback was called
		expect(failureCalled).toBe(true);
		// Verify exactly 1 notice
		expect(notices).toHaveLength(1);
		// Verify notice does NOT contain the preset name (security: prevent preset discovery by non-owners)
		expect(notices[0]).not.toContain(`preset-${errorCode}`);
		// Verify generic message is in conversation notice
		expect(notices[0]).toContain("the configured model preset could not be applied");
		// The operator log keeps the exact preset name
		const preflightLog = logs.find((log) => log.includes("persona_send_preflight_rejected"));
		expect(preflightLog).toBeDefined();
		expect(preflightLog).toContain(`preset-${errorCode}`);
	});
}

class PrincipalGatedPort extends ScriptedSessionPort {
	refusals = 0;

	override async ensureSessionPrincipal(
		input: Parameters<ScriptedSessionPort["ensureSessionPrincipal"]>[0],
	): Promise<void> {
		await super.ensureSessionPrincipal(input);
		if (this.refusals > 0) {
			this.refusals -= 1;
			throw new Error("live session principal refresh refused");
		}
	}
}

test("a stored live session verifies its principal before dispatch and holds while refresh is refused", async () => {
	const port = new PrincipalGatedPort();
	const timers: Array<{ readonly work: () => void; readonly delayMs: number }> = [];
	await harness(port, {}, undefined, {
		setTimeout: (work, delayMs) => {
			const timer = { work, delayMs };
			timers.push(timer);
			return timer;
		},
		clearTimeout: () => {},
	});
	enqueue("principal-first", "first");
	await manager!.notifyInbound(KEY);
	expect(port.sends).toHaveLength(1);
	port.complete(port.sends[0]!.opRef, "first answer");
	await eventually(() => manager!.state(KEY) === "idle", "first turn did not settle");
	const checksBefore = port.principalChecks.length;
	port.refusals = 1;
	enqueue("principal-second", "second");
	await manager!.notifyInbound(KEY);
	await eventually(
		() => port.principalChecks.length === checksBefore + 1,
		"stored binding principal was not checked before dispatch",
	);
	expect(port.sends).toHaveLength(1);
	expect(port.principalChecks.at(-1)).toMatchObject({
		originKey: KEY,
		sessionId: port.sends[0]!.sessionId,
	});
	await eventually(() => timers.length > 0, "principal refresh refusal did not schedule a retry");
	timers[0]!.work();
	await eventually(() => port.sends.length === 2, "retried dispatch did not send after principal refresh");
	expect(port.sends[1]!.text).toBe("second");
	port.complete(port.sends[1]!.opRef, "second answer");
	await eventually(() => manager!.state(KEY) === "idle", "second turn did not settle");
});

test("a recovered legacy active turn holds steering until its principal can be refreshed", async () => {
	class LegacyActivePort extends ScriptedSessionPort {
		refusePrincipal = true;

		override async ensureSessionPrincipal(
			input: Parameters<ScriptedSessionPort["ensureSessionPrincipal"]>[0],
		): Promise<void> {
			this.principalChecks.push(input);
			if (this.refusePrincipal) throw new Error("live host is busy and cannot refresh its principal");
		}
	}
	const port = new LegacyActivePort();
	const logs: string[] = [];
	await harness(port, {}, (line) => logs.push(line));
	enqueue("legacy-first", "first");
	await manager!.notifyInbound(KEY);
	await eventually(() => port.sends.length === 1, "first turn did not start");
	const first = port.sends[0]!;
	enqueue("legacy-follow-up", "follow up while active");
	await manager!.stop();
	database!.close();
	database = await Store.open(join(home, "gateway.db"));
	registerFixtureBindings(port);
	manager = new PersonaSessionManager({
		database,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		log: (line) => logs.push(line),
		onTurnStart: ({ trigger, turn }) => {
			latestOpRef = turn.opRef;
			return { text: trigger.body };
		},
	});
	await manager.recover();
	await eventually(() => manager!.state(KEY) === "turn-running", "active legacy turn was not recovered");
	await manager.notifyInbound(KEY);
	expect(port.steers).toHaveLength(0);
	expect(database!.inbox.pendingOldest(KEY)?.message_id).toBe("legacy-follow-up");
	expect(port.principalChecks.some((check) => check.sessionId === first.sessionId)).toBe(true);
	expect(logs.some((line) => line.startsWith("steer_principal_hold "))).toBe(true);
	port.refusePrincipal = false;
	port.complete(first.opRef, "first answer");
	await manager.tick(KEY);
	await manager.notifyInbound(KEY);
	await eventually(() => port.sends.length === 2, "follow-up was not dispatched after principal refresh");
	expect(port.steers).toHaveLength(0);
	expect(port.sends[1]!.text).toContain("follow up while active");
});
