import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	DEFAULT_SESSIONS_BUSY_STALL_MS,
	DEFAULT_SESSIONS_RETIRED_HOLD_ABANDON_MS,
	DEFAULT_SESSIONS_UNRESOLVED_HOLD_MS,
} from "../src/config";
import {
	type EscalationNoticeReceipt,
	type PersonaBindHoldInput,
	PersonaSessionManager,
	personaTurnOpRef,
	RETIRED_HOLD_PARKED_PROBE_MS,
	UNRESOLVED_HOLD_ESCALATED,
} from "../src/orchestrator/persona-session";
import { RelayClosedError, RelayRequestTimeoutError } from "../src/orchestrator/tail-runner";
import { BrokerAuthorityError, Store } from "../src/store";
import { ScriptedSessionPort, type ScriptedTailHandle } from "./session-port.fake";

let home = "";
let database: Store | undefined;

afterEach(async () => {
	database?.close();
	database = undefined;
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
});

async function until(check: () => boolean): Promise<void> {
	for (let i = 0; i < 400 && !check(); i++) await new Promise((resolve) => setTimeout(resolve, 5));
	expect(check()).toBe(true);
}

/** A host whose status reads can be forced to `unknown`, as after an endpoint loss. */
class HoldPort extends ScriptedSessionPort {
	readonly unknownOps = new Set<string>();

	override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
		if (this.unknownOps.has(input.opRef))
			return { operationRef: input.opRef, status: { status: "unknown" as const }, summaryCompleted: false };
		return await super.status(input);
	}
}

const MINUTE = 60_000;

/** Timers the manager schedules, fired only when the test advances virtual time. */
class VirtualClock {
	#now = Date.now();
	#timers = new Set<{ at: number; work: () => void }>();

	managerOptions() {
		return {
			now: () => this.#now,
			setTimeout: (work: () => void, delayMs: number) => {
				const timer = { at: this.#now + delayMs, work };
				this.#timers.add(timer);
				return timer;
			},
			clearTimeout: (timer: unknown) => {
				this.#timers.delete(timer as { at: number; work: () => void });
			},
		};
	}

	/** Advances to `untilMs`, firing every due timer in order and letting its async work run. */
	async advance(byMs: number): Promise<void> {
		const until = this.#now + byMs;
		for (;;) {
			const due = [...this.#timers].filter((timer) => timer.at <= until).sort((a, b) => a.at - b.at)[0];
			if (!due) break;
			this.#timers.delete(due);
			this.#now = Math.max(this.#now, due.at);
			due.work();
			for (let i = 0; i < 20; i++) await new Promise((resolve) => setTimeout(resolve, 0));
		}
		this.#now = until;
	}
}

/** The broker's answer for a session id it no longer serves. */
function endpointStale(): Error {
	return Object.assign(new Error("endpoint_stale: session is not live"), { code: "endpoint_stale" });
}

async function heldOrigin(
	name: string,
	options: {
		heldForMs: number;
		live: boolean;
		reuseHome?: boolean;
		newerMessage?: boolean;
		clock?: VirtualClock;
		retiredHoldAbandonMs?: number;
		noticeReceipt?: () => EscalationNoticeReceipt;
		/** Process-exit evidence for the held session's host (default: none). */
		hostExited?: boolean;
		/** Seed the current-version bind provenance marker (default: true). */
		provenance?: boolean;
		/** Persist a send attempt (default: true). */
		attempted?: boolean;
	},
) {
	if (!options.reuseHome) home = await mkdtemp(join(tmpdir(), "gajaeway-unresolved-hold-"));
	database = await Store.open(join(home, "gateway.db"));
	const db = database;
	const port = new HoldPort({
		onBind: (input) => `session-${input.epoch}`,
		onSend: (input, scripted) => scripted.complete(input.opRef, `answer to ${input.opRef}`),
	});
	const originKey = `loopback/loopback/${name}`;
	const originRefJson = JSON.stringify({ platform: "loopback", kind: "loopback", conversationId: name });
	const repo = join(home, "workspace");
	const binding = await port.bind({ originKey, epoch: 0, repo });
	expect(db.transaction((tx) => db.bindings.bindAtEpoch(tx, originKey, binding.sessionId, 0))).toBe(true);
	const enqueue = (messageId: string, body: string, receivedAt: string) =>
		expect(
			db.transaction((tx) => db.inbox.enqueue(tx, { messageId, originKey, originRefJson, body, receivedAt })),
		).toBe(true);
	const sentAt = new Date(Date.now() - options.heldForMs).toISOString();
	enqueue("m-held", "the ambiguous request", sentAt);
	const heldOpRef = personaTurnOpRef("hold-test", originKey, 0, "m-held");
	db.transaction((tx) => {
		db.inbox.bindTurn(tx, {
			messageId: "m-held",
			originKey,
			epoch: 0,
			opRef: heldOpRef,
			sessionId: binding.sessionId,
			dispatchedAt: sentAt,
		});
		if (options.provenance !== false) db.core.metaSet(`retired-hold-activity-provenance:${heldOpRef}`, "1");
		if (options.attempted !== false) expect(db.inbox.markSendAttempted(tx, heldOpRef, [], sentAt)).toBe(true);
	});
	port.setSessionState(binding.sessionId, { live: options.live });
	port.setHostIncarnation(binding.sessionId, "linux:1001");
	port.setActivity(binding.sessionId, "idle", 500);
	port.setHostExited(binding.sessionId, options.hostExited ?? false);
	if (options.newerMessage !== false) enqueue("m-next", "a newer message", new Date().toISOString());
	const logs: string[] = [];
	const notices: PersonaBindHoldInput[] = [];
	const answers: Array<{ opRef: string; text: string }> = [];
	let noticeFailures = 0;
	const startManager = () =>
		new PersonaSessionManager({
			database: db,
			port,
			instanceId: "hold-test",
			repo,
			unresolvedHoldMs: 10 * MINUTE,
			...(options.retiredHoldAbandonMs ? { retiredHoldAbandonMs: options.retiredHoldAbandonMs } : {}),
			...(options.noticeReceipt ? { escalationNoticeReceipt: options.noticeReceipt } : {}),
			...(options.clock ? options.clock.managerOptions() : {}),
			log: (line: string) => logs.push(line),
			onBindHold: (input) => {
				if (noticeFailures > 0) {
					noticeFailures--;
					throw new Error("adapter offline");
				}
				notices.push(input);
			},
			onTurnStart: ({ trigger, turn }) => ({
				text: trigger.body,
				onTerminal: ({ text }) => {
					answers.push({ opRef: turn.opRef, text });
				},
			}),
		});
	const manager = startManager();
	return {
		db,
		port,
		originKey,
		binding,
		heldOpRef,
		logs,
		notices,
		answers,
		manager,
		startManager,
		enqueue,
		failNotices: (count: number) => {
			noticeFailures = count;
		},
	};
}

test("a durable broker exit receipt does not bypass the bounded hold after a gateway restart (#970)", async () => {
	const f = await heldOrigin("broker-restart-exit-receipt", { heldForMs: 30_000, live: false });
	const receipt = f.port.setExitReceipt(f.binding.sessionId, {
		hostIncarnation: "linux:1001",
		reason: "process_exited",
	});
	await f.manager.stop();
	const restarted = f.startManager();
	try {
		await restarted.recover();
		expect(f.port.sends).toHaveLength(0);
		expect(f.db.bindings.getSessionRecord(f.originKey)?.epoch).toBe(0);
		expect(f.notices).toHaveLength(0);
		expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(false);
		expect(f.port.acknowledgedExitReceipts).not.toContain(receipt.receiptId);
		expect(f.db.core.metaGet(`session-exit-receipt-ack:${f.heldOpRef}`)).toBeUndefined();
		const held = f.logs.find(
			(line) =>
				line.startsWith("recovery_hold ") &&
				line.includes(`opRef=${f.heldOpRef}`) &&
				line.includes("reason=operation_state_unknown"),
		);
		expect(held).toBeDefined();
	} finally {
		await restarted.stop();
	}
});

test("a matching exit-receipt acknowledgement is persisted on bounded escalation and retried after a restart (#970)", async () => {
	const f = await heldOrigin("broker-restart-ack-retry", { heldForMs: 11 * MINUTE, live: false });
	const receipt = f.port.setExitReceipt(f.binding.sessionId, {
		hostIncarnation: "linux:1001",
		reason: "process_exited",
	});
	const ackKey = `session-exit-receipt-ack:${f.heldOpRef}`;
	const acknowledge = f.port.acknowledgeExitReceipt.bind(f.port);
	let failAck = true;
	f.port.acknowledgeExitReceipt = async (input) => {
		if (failAck) throw new Error("ack transport failed");
		return await acknowledge(input);
	};
	await f.manager.stop();
	const restarted = f.startManager();
	try {
		await restarted.recover();
		await until(() => f.port.sends.length === 1);
		expect(f.port.acknowledgedExitReceipts).not.toContain(receipt.receiptId);
		expect(f.db.core.metaGet(ackKey)).toBeDefined();
		expect(f.logs.some((line) => line.startsWith("session_exit_receipt_ack_failed"))).toBe(true);
	} finally {
		await restarted.stop();
	}
	failAck = false;
	const retried = f.startManager();
	try {
		await retried.recover();
		await until(() => f.port.acknowledgedExitReceipts.includes(receipt.receiptId));
		expect(f.db.core.metaGet(ackKey)).toBeUndefined();
	} finally {
		await retried.stop();
	}
});

test("an unconfirmed exit-receipt acknowledgement survives terminal completion and is retried once (#1043)", async () => {
	const f = await heldOrigin("terminal-ack-survives", { heldForMs: 11 * MINUTE, live: false });
	const receipt = f.port.setExitReceipt(f.binding.sessionId, {
		hostIncarnation: "linux:1001",
		reason: "process_exited",
	});
	const ackKey = `session-exit-receipt-ack:${f.heldOpRef}`;
	const acknowledge = f.port.acknowledgeExitReceipt.bind(f.port);
	let failAck = true;
	let successfulAcks = 0;
	f.port.acknowledgeExitReceipt = async (input) => {
		if (failAck) throw new Error("ack transport failed");
		const acknowledged = await acknowledge(input);
		if (acknowledged) successfulAcks++;
		return acknowledged;
	};
	await f.manager.stop();
	const first = f.startManager();
	try {
		await first.recover();
		await until(() => f.port.sends.length === 1);
		expect(f.db.core.metaGet(ackKey)).toBeDefined();
		// The held turn settles terminally while its acknowledgement still fails.
		f.port.setSessionState(f.binding.sessionId, { live: true });
		f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
		f.port.complete(f.heldOpRef, "late answer");
		await first.reconcile(f.originKey);
		await until(() => f.db.inbox.turnRow(f.heldOpRef)?.turn_state === "done");
		expect(f.db.core.metaGet(ackKey)).toBeDefined();
		expect(f.port.acknowledgedExitReceipts).not.toContain(receipt.receiptId);
		expect(successfulAcks).toBe(0);
		failAck = false;
		await first.reconcile(f.originKey);
		await until(() => f.port.acknowledgedExitReceipts.includes(receipt.receiptId));
		expect(f.db.core.metaGet(ackKey)).toBeUndefined();
		expect(successfulAcks).toBe(1);
	} finally {
		await first.stop();
	}
	const restarted = f.startManager();
	try {
		await restarted.recover();
		await restarted.reconcile(f.originKey);
		expect(successfulAcks).toBe(1);
		expect(f.db.core.metaGet(ackKey)).toBeUndefined();
	} finally {
		await restarted.stop();
	}
});

test("an unsupported exit-receipt acknowledgement preserves the durable retry marker (#1043)", async () => {
	const f = await heldOrigin("terminal-ack-unsupported", { heldForMs: 11 * MINUTE, live: false });
	const receipt = f.port.setExitReceipt(f.binding.sessionId, {
		hostIncarnation: "linux:1001",
		reason: "process_exited",
	});
	const ackKey = `session-exit-receipt-ack:${f.heldOpRef}`;
	// A pinned older GJC runtime or broker without exit-receipt support resolves
	// false without sending an acknowledgement.
	let supported = false;
	const acknowledge = f.port.acknowledgeExitReceipt.bind(f.port);
	f.port.acknowledgeExitReceipt = async (input) => (supported ? await acknowledge(input) : false);
	await f.manager.stop();
	const unsupported = f.startManager();
	try {
		await unsupported.recover();
		await until(() => f.port.sends.length === 1);
		expect(f.db.core.metaGet(ackKey)).toBeDefined();
		await unsupported.reconcile(f.originKey);
		expect(f.db.core.metaGet(ackKey)).toBeDefined();
		expect(f.port.acknowledgedExitReceipts).not.toContain(receipt.receiptId);
	} finally {
		await unsupported.stop();
	}
	supported = true;
	const capable = f.startManager();
	try {
		await capable.recover();
		await until(() => f.port.acknowledgedExitReceipts.includes(receipt.receiptId));
		expect(f.db.core.metaGet(ackKey)).toBeUndefined();
	} finally {
		await capable.stop();
	}
});

test("a stale exit-receipt ack marker retired by cutover does not abort origin recovery (#1043)", async () => {
	const f = await heldOrigin("terminal-ack-cutover", { heldForMs: 11 * MINUTE, live: false });
	const receipt = f.port.setExitReceipt(f.binding.sessionId, {
		hostIncarnation: "linux:1001",
		reason: "process_exited",
	});
	const ackKey = `session-exit-receipt-ack:${f.heldOpRef}`;
	f.port.acknowledgeExitReceipt = async () => {
		throw new Error("ack transport failed");
	};
	await f.manager.stop();
	const first = f.startManager();
	try {
		await first.recover();
		await until(() => f.port.sends.length === 1);
		expect(f.db.core.metaGet(ackKey)).toBeDefined();
	} finally {
		await first.stop();
	}
	f.db.transaction((tx) =>
		f.db.bindings.cutoverBrokerAuthority(tx, {
			expectedAuthority: f.db.bindings.authority,
			targetAuthority: { canonicalAgentDir: join(home, "next-agent"), identity: "next-owner" },
			evidence: "test stale exit-receipt marker retirement",
			disposition: "quarantine",
		}),
	);
	expect(f.db.bindings.isRetiredSession(f.binding.sessionId)).toBe(true);
	let ackAttempts = 0;
	f.port.acknowledgeExitReceipt = async () => {
		ackAttempts++;
		throw new BrokerAuthorityError("unowned_session");
	};
	const restarted = f.startManager();
	try {
		await restarted.recover();
		await restarted.reconcile(f.originKey);
		expect(f.db.core.metaGet(ackKey)).toBeUndefined();
		expect(f.port.acknowledgedExitReceipts).not.toContain(receipt.receiptId);
		expect(ackAttempts).toBe(0);
		expect(
			f.logs.some(
				(line) =>
					line.startsWith("session_exit_receipt_ack_retired") && line.includes("reason=cutover_retired_session"),
			),
		).toBe(true);
	} finally {
		await restarted.stop();
	}
});

test("an unowned-session acknowledgement retires its stale marker and reconcile continues (#1043)", async () => {
	const f = await heldOrigin("terminal-ack-unowned", { heldForMs: 11 * MINUTE, live: false });
	f.port.setExitReceipt(f.binding.sessionId, {
		hostIncarnation: "linux:1001",
		reason: "process_exited",
	});
	const ackKey = `session-exit-receipt-ack:${f.heldOpRef}`;
	f.port.acknowledgeExitReceipt = async () => {
		throw new Error("ack transport failed");
	};
	await f.manager.stop();
	const first = f.startManager();
	try {
		await first.recover();
		await until(() => f.port.sends.length === 1);
		expect(f.db.core.metaGet(ackKey)).toBeDefined();
	} finally {
		await first.stop();
	}
	let ackAttempts = 0;
	f.port.acknowledgeExitReceipt = async () => {
		ackAttempts++;
		throw new BrokerAuthorityError("unowned_session");
	};
	const restarted = f.startManager();
	try {
		await restarted.recover();
		await restarted.reconcile(f.originKey);
		expect(f.db.core.metaGet(ackKey)).toBeUndefined();
		expect(ackAttempts).toBeGreaterThan(0);
		expect(
			f.logs.some(
				(line) => line.startsWith("session_exit_receipt_ack_retired") && line.includes("reason=unowned_session"),
			),
		).toBe(true);
	} finally {
		await restarted.stop();
	}
});

test("negative liveness after a broker restart without an exact exit receipt still holds until unresolvedHoldMs (#970)", async () => {
	const f = await heldOrigin("broker-restart-no-receipt", { heldForMs: 30_000, live: false });
	try {
		await f.manager.recover();
		expect(f.port.sends).toHaveLength(0);
		expect(f.db.bindings.getSessionRecord(f.originKey)?.epoch).toBe(0);
		expect(f.notices).toHaveLength(0);
		expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(false);
		expect(
			f.logs.some(
				(line) =>
					line.startsWith("recovery_hold ") &&
					line.includes(`opRef=${f.heldOpRef}`) &&
					line.includes("reason=operation_state_unknown"),
			),
		).toBe(true);
	} finally {
		await f.manager.stop();
	}
});

test("an exit receipt for a different host incarnation is not acknowledged for the held turn (#970)", async () => {
	const f = await heldOrigin("broker-restart-other-host", { heldForMs: 11 * MINUTE, live: false });
	try {
		const receipt = f.port.setExitReceipt(f.binding.sessionId, {
			hostIncarnation: "linux:9999",
			reason: "host_unregistered",
		});
		// A broker that ignores the host filter still cannot settle the wrong host.
		f.port.exitReceipt = async () => receipt;
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		expect(f.port.sends[0]?.text).toContain("a newer message");
		expect(f.notices).toHaveLength(1);
		expect(f.port.acknowledgedExitReceipts).not.toContain(receipt.receiptId);
		expect(f.db.core.metaGet(`session-exit-receipt-ack:${f.heldOpRef}`)).toBeUndefined();
	} finally {
		await f.manager.stop();
	}
});

for (const receipt of ["absent", "h1"] as const) {
	test(`a replacement host resuming during the exit-receipt query blocks escalation (${receipt})`, async () => {
		const f = await heldOrigin(`resume-during-receipt-${receipt}`, { heldForMs: 11 * MINUTE, live: false });
		try {
			f.db.core.metaSet(`turn-host-incarnation:${f.heldOpRef}`, "linux:1001");
			const seeded = f.port.setExitReceipt(f.binding.sessionId, {
				hostIncarnation: "linux:1001",
				reason: "process_exited",
			});
			f.port.exitReceipt = async () => {
				// H2 resumes the same session while the receipt query is pending.
				f.port.setHostIncarnation(f.binding.sessionId, "linux:1002");
				f.port.setSessionState(f.binding.sessionId, { live: true });
				return receipt === "h1" ? seeded : undefined;
			};
			await f.manager.recover();
			expect(f.port.sends).toHaveLength(0);
			expect(f.db.bindings.getSessionRecord(f.originKey)?.epoch).toBe(0);
			expect(f.notices).toHaveLength(0);
			expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(false);
			expect(f.port.acknowledgedExitReceipts).toHaveLength(0);
		} finally {
			await f.manager.stop();
		}
	});
}

test("a prior host's exit receipt cannot escalate after the same session resumes on another host (#970)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("resume-new-host-exit-receipt", { heldForMs: 30_000, live: true, clock });
	try {
		// Dispatch observed H1; the same session has since resumed on H2.
		f.db.core.metaSet(`turn-host-incarnation:${f.heldOpRef}`, "linux:1001");
		f.port.setHostIncarnation(f.binding.sessionId, "linux:1002");
		f.port.setExitReceipt(f.binding.sessionId, {
			hostIncarnation: "linux:1001",
			reason: "process_exited",
		});
		await f.manager.recover();
		// Under the bound the receipt cannot shorten the hold.
		expect(f.port.sends).toHaveLength(0);
		expect(f.db.bindings.getSessionRecord(f.originKey)?.epoch).toBe(0);
		await clock.advance(11 * MINUTE);
		await f.manager.reconcile(f.originKey);
		// The replacement host's liveness still blocks receipt escalation past the bound.
		expect(f.port.sends).toHaveLength(0);
		expect(f.db.bindings.getSessionRecord(f.originKey)?.epoch).toBe(0);
		expect(f.notices).toHaveLength(0);
		expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(false);
		expect(f.port.acknowledgedExitReceipts).toHaveLength(0);
	} finally {
		await f.manager.stop();
	}
});

test("a held ambiguous turn on a dead host past the bound moves to a retired hold and the origin answers new messages (#686)", async () => {
	const f = await heldOrigin("escalated", { heldForMs: 11 * MINUTE, live: false });
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		const [next] = f.port.sends;
		expect(next!.text).toContain("a newer message");
		expect(next!.sessionId).toBe("session-1");
		// The held op is never resent.
		expect(f.port.sends.some((send) => send.opRef === f.heldOpRef)).toBe(false);
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).toBe("bound");
		expect(f.db.bindings.getSessionRecord(f.originKey)?.epoch).toBe(1);
		expect(f.notices).toHaveLength(1);
		expect(f.notices[0]).toMatchObject({ originKey: f.originKey, reason: UNRESOLVED_HOLD_ESCALATED });
		expect(f.notices[0]!.trigger.message_id).toBe("m-held");
		const escalated = f.logs.find((line) => line.startsWith("recovery_hold_escalated"));
		expect(escalated).toContain(`opRef=${f.heldOpRef}`);
		expect(escalated).toContain("nextEpoch=1");
		expect(escalated).toMatch(/heldMs=\d+/);
		expect(escalated).toContain("live=false");
		await until(() => f.db.inbox.turnRow(next!.opRef)?.turn_state === "done");

		// The late outcome of the held op is still reconciled, never dropped or resent.
		f.port.setSessionState(f.binding.sessionId, { live: true });
		// (the seed below records the broker-side acceptance as a scripted send entry)
		f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: next!.repo, text: "", opRef: f.heldOpRef });
		f.port.complete(f.heldOpRef, "late answer");
		await f.manager.reconcile(f.originKey);
		await until(() => f.db.inbox.turnRow(f.heldOpRef)?.turn_state === "done");
		await f.manager.tick();
		expect(f.port.sends.map((send) => send.opRef)).toEqual([next!.opRef, f.heldOpRef]);
		expect(f.port.sendAttempts.filter((send) => send.opRef === f.heldOpRef)).toHaveLength(1);
		expect(f.notices).toHaveLength(1);
		// The late answer reaches the origin, as the hold notice promised.
		expect(f.answers).toContainEqual({ opRef: f.heldOpRef, text: "late answer" });
	} finally {
		await f.manager.stop();
	}
});

test("an unresolved turn under the bound keeps holding its origin (#686)", async () => {
	const f = await heldOrigin("under-bound", { heldForMs: 2 * MINUTE, live: false });
	try {
		await f.manager.recover();
		await f.manager.tick();
		expect(f.port.sends).toHaveLength(0);
		expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(false);
		expect(f.logs.some((line) => line.includes("reason=operation_state_unknown"))).toBe(true);
		expect(f.notices).toHaveLength(0);
	} finally {
		await f.manager.stop();
	}
});

test("an unresolved turn whose host is still live is never escalated, however long it is held (#686)", async () => {
	const f = await heldOrigin("live-host", { heldForMs: 60 * MINUTE, live: true });
	try {
		await f.manager.recover();
		await f.manager.tick();
		expect(f.port.sends).toHaveLength(0);
		expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(false);
		expect(f.notices).toHaveLength(0);
	} finally {
		await f.manager.stop();
	}
});

test("an adopted turn swept as unknown escalates once its host dies past the bound (#686)", async () => {
	const f = await heldOrigin("adopted", { heldForMs: 11 * MINUTE, live: true });
	// Accepted and running when the gateway restarted: recovery adopts it as current.
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	const gatewaySends = () => f.port.sends.filter((send) => send.opRef !== f.heldOpRef);
	try {
		await f.manager.recover();
		expect(gatewaySends()).toHaveLength(0);
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).toBe("accepted");
		// Then the host dies and the op's state can no longer be read.
		f.port.unknownOps.add(f.heldOpRef);
		f.port.setSessionState(f.binding.sessionId, { live: false });
		// The newer message was steered into the then-live turn; this one arrives while it is wedged.
		f.enqueue("m-later", "a message after the host died", new Date().toISOString());
		await f.manager.reconcile(f.originKey);
		await until(() => gatewaySends().length === 1);
		expect(gatewaySends()[0]!.text).toContain("a message after the host died");
		expect(gatewaySends()[0]!.sessionId).toBe("session-1");
		expect(f.port.sendAttempts.filter((send) => send.opRef === f.heldOpRef)).toHaveLength(1);
		expect(f.notices.map((notice) => notice.reason)).toEqual([UNRESOLVED_HOLD_ESCALATED]);
		expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(true);
	} finally {
		await f.manager.stop();
	}
});

test("an escalated hold keeps its late answer across a restart (#686)", async () => {
	const f = await heldOrigin("restart", { heldForMs: 11 * MINUTE, live: false });
	await f.manager.recover();
	await until(() => f.port.sends.length === 1);
	await f.manager.stop();
	// The gateway restarts; then the held op finishes.
	f.port.setSessionState(f.binding.sessionId, { live: true });
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	f.port.complete(f.heldOpRef, "late answer after restart");
	const restarted = f.startManager();
	try {
		await restarted.recover();
		await restarted.reconcile(f.originKey);
		await until(() => f.db.inbox.turnRow(f.heldOpRef)?.turn_state === "done");
		expect(f.answers).toContainEqual({ opRef: f.heldOpRef, text: "late answer after restart" });
		expect(f.port.sendAttempts.filter((send) => send.opRef === f.heldOpRef)).toHaveLength(1);
		expect(f.notices).toHaveLength(1);
	} finally {
		await restarted.stop();
	}
});

test("a detached escalated hold on a dead host drains, is readopted and delivers its late answer once", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-escalated", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
	});
	const attachTail = f.port.attachTail.bind(f.port);
	f.port.setHostExited(f.binding.sessionId, true);
	f.port.attachTail = async (input) => {
		if (input.sessionId === f.binding.sessionId) throw endpointStale();
		return await attachTail(input);
	};
	try {
		await f.manager.recover();
		expect(f.notices).toHaveLength(1);
		// Exercise the failed reattach and the still-unknown periodic status read (#715).
		await clock.advance(25);
		await f.manager.reconcile(f.originKey);
		expect(f.port.getTailHandles(f.binding.sessionId).size).toBe(0);
		expect(f.logs.some((line) => line.includes("reason=retired_tail_reattach_failed"))).toBe(true);
		await expect(f.manager.drainForRestart("escalated-drain", 20)).resolves.toBe("drained");
		expect(f.db.inbox.turnRow(f.heldOpRef)).toMatchObject({ state: "pending", turn_state: "bound" });
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeDefined();
		await f.manager.stop();
		const restarted = f.startManager();
		try {
			await restarted.recover();
			expect(f.logs).toContainEqual(expect.stringContaining(`opRef=${f.heldOpRef} reason=unresolved_hold_readopted`));
			await expect(restarted.drainForRestart("readopted-drain", 20)).resolves.toBe("drained");
			expect(f.db.inbox.turnRow(f.heldOpRef)).toMatchObject({ state: "pending", turn_state: "bound" });
			expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeDefined();
			expect(f.port.sendAttempts).toHaveLength(0);
			expect(f.notices).toHaveLength(1);
			// The same operation later completes; recovery must deliver it, never resend it.
			f.port.setSessionState(f.binding.sessionId, { live: true });
			f.port.setHostExited(f.binding.sessionId, false);
			f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
			const sendsBeforeCompletion = f.port.sendAttempts.length;
			f.port.complete(f.heldOpRef, "late answer after drained restart");
			await restarted.reconcile(f.originKey);
			// A second sweep settles the existing one-read terminal-evidence grace.
			await restarted.reconcile(f.originKey);
			await until(() => f.db.inbox.turnRow(f.heldOpRef)?.turn_state === "done");
			await restarted.reconcile(f.originKey);
			expect(f.answers).toEqual([{ opRef: f.heldOpRef, text: "late answer after drained restart" }]);
			expect(f.db.inbox.turnRow(f.heldOpRef)).toMatchObject({ state: "done", turn_state: "done" });
			expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeUndefined();
			expect(f.port.sendAttempts).toHaveLength(sendsBeforeCompletion);
		} finally {
			await restarted.stop();
		}
	} finally {
		await f.manager.stop();
	}
});

test("a detached retired hold without an escalation marker still blocks restart drain", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-retired", {
		heldForMs: 2 * MINUTE,
		live: true,
		newerMessage: false,
		clock,
	});
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	try {
		await f.manager.recover();
		await f.manager.reset(
			f.originKey,
			JSON.stringify({ platform: "loopback", kind: "loopback", conversationId: "restart-drain-retired" }),
		);
		expect(f.logs.some((line) => line.includes(`opRef=${f.heldOpRef}`) && line.includes("reason=/new"))).toBe(true);
		expect(f.port.getTailHandles(f.binding.sessionId).size).toBe(0);
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeUndefined();
		await expect(f.manager.drainForRestart("retired-drain", 20)).resolves.toBe("timed_out");
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).toBe("accepted");
	} finally {
		await f.manager.stop();
	}
});

test("an escalated hold with a successfully reattached tail still blocks restart drain", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-reattached", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
	});
	f.port.setHostExited(f.binding.sessionId, true);
	try {
		await f.manager.recover();
		expect(f.notices).toHaveLength(1);
		expect(f.port.getTailHandles(f.binding.sessionId).size).toBe(0);
		await expect(f.manager.drainForRestart("reattached-drain", 20)).resolves.toBe("drained");
		// The real retired-reattach timer opens a tail and clears detached.
		f.port.setSessionState(f.binding.sessionId, { live: true });
		await clock.advance(25);
		expect(f.port.getTailHandles(f.binding.sessionId).size).toBe(1);
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeDefined();
		await expect(f.manager.drainForRestart("reattached-drain", 20)).resolves.toBe("timed_out");
		expect(f.db.inbox.turnRow(f.heldOpRef)).toMatchObject({ state: "pending", turn_state: "bound" });
	} finally {
		await f.manager.stop();
	}
});

for (const live of [true, false]) {
	test(`a detached escalated in-flight hold blocks restart drain on a ${live ? "live" : "dead"} host`, async () => {
		const clock = new VirtualClock();
		const f = await heldOrigin(`restart-drain-in-flight-${live}`, {
			heldForMs: 11 * MINUTE,
			live: true,
			newerMessage: false,
			clock,
		});
		f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
		try {
			await f.manager.recover();
			const handle = [...f.port.getTailHandles(f.binding.sessionId)][0] as ScriptedTailHandle | undefined;
			expect(handle).toBeDefined();
			f.port.attachTail = async () => {
				throw endpointStale();
			};
			handle?.die();
			await clock.advance(0);
			// CLI status stays in_flight while real relay-loss evidence ages into escalation.
			for (let i = 0; i < 22; i++) {
				await clock.advance(30_000);
				await f.manager.reconcile(f.originKey);
			}
			expect(f.notices.map((notice) => notice.reason)).toEqual([UNRESOLVED_HOLD_ESCALATED]);
			expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeDefined();
			expect(f.port.getTailHandles(f.binding.sessionId).size).toBe(0);
			expect(f.logs.some((line) => line.includes("reason=retired_tail_reattach_failed"))).toBe(true);
			// Even a subsequently dead host cannot override the operation's active status.
			f.port.setSessionState(f.binding.sessionId, { live });
			f.port.setHostExited(f.binding.sessionId, !live);
			await expect(
				f.port.status({ sessionId: f.binding.sessionId, repo: "", opRef: f.heldOpRef }),
			).resolves.toMatchObject({ status: { status: "in_flight" } });
			await expect(f.manager.drainForRestart(`in-flight-drain-${live}`, 20)).resolves.toBe("timed_out");
			expect(f.answers).toHaveLength(0);
		} finally {
			await f.manager.stop();
		}
	});
}

for (const evidence of ["live-process", "unreadable-exit", "failed-exit-probe", "missing-exit-probe"] as const) {
	test(`a detached escalated hold blocks restart drain with ${evidence} evidence`, async () => {
		const clock = new VirtualClock();
		const f = await heldOrigin(`restart-drain-${evidence}`, {
			heldForMs: 11 * MINUTE,
			live: false,
			newerMessage: false,
			clock,
		});
		f.port.attachTail = async () => {
			throw endpointStale();
		};
		try {
			await f.manager.recover();
			expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeDefined();
			if (evidence === "live-process") {
				f.port.setSessionState(f.binding.sessionId, { live: true });
				f.port.setHostExited(f.binding.sessionId, false);
			} else if (evidence === "unreadable-exit") {
				f.port.hostExited = async () => false;
			} else if (evidence === "failed-exit-probe") {
				f.port.hostExited = async () => {
					throw new Error("ps unreadable");
				};
			} else {
				Object.defineProperty(f.port, "hostExited", { value: undefined });
			}
			await expect(f.manager.drainForRestart(`evidence-${evidence}`, 20)).resolves.toBe("timed_out");
		} finally {
			await f.manager.stop();
		}
	});
}

for (const [label, operationRef] of [
	["a mismatched", "other-op-ref"],
	["a missing", ""],
] as const) {
	for (const reported of ["terminal_ok", "unknown"] as const) {
		test(`a detached escalated hold whose fresh ${reported} report carries ${label} operation identity blocks restart drain on an exited host`, async () => {
			const clock = new VirtualClock();
			const f = await heldOrigin(`restart-drain-${operationRef || "missing"}-ref-${reported}`, {
				heldForMs: 11 * MINUTE,
				live: false,
				newerMessage: false,
				clock,
			});
			f.port.attachTail = async () => {
				throw endpointStale();
			};
			try {
				await f.manager.recover();
				expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeDefined();
				f.port.setHostExited(f.binding.sessionId, true);
				const status = f.port.status.bind(f.port);
				f.port.status = async (input) => {
					const result = await status(input);
					if (input.opRef !== f.heldOpRef) return result;
					return { ...result, operationRef, status: { status: reported } };
				};
				// A report about another (or no) operation is not evidence that the held one is inactive.
				await expect(f.manager.drainForRestart(`${operationRef || "missing"}-ref-${reported}`, 20)).resolves.toBe(
					"timed_out",
				);
				expect(f.db.inbox.turnRow(f.heldOpRef)).toMatchObject({ state: "pending", turn_state: "bound" });
			} finally {
				await f.manager.stop();
			}
		});
	}
}

test("a detached escalated hold whose status endpoint is stale drains on a dead host", async () => {
	// The production shape: `gjc sdk session status` fails with endpoint_stale for good
	// and the host is gone, so the hold can never settle and no producer is running.
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-stale-endpoint", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
	});
	f.port.setHostExited(f.binding.sessionId, true);
	f.port.attachTail = async () => {
		throw endpointStale();
	};
	f.port.status = async () => {
		throw endpointStale();
	};
	try {
		await f.manager.recover();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeDefined();
		await expect(f.manager.drainForRestart("stale-endpoint-drain", 20)).resolves.toBe("drained");
		expect(f.db.inbox.turnRow(f.heldOpRef)).toMatchObject({ state: "pending", turn_state: "bound" });
	} finally {
		await f.manager.stop();
	}
});

test("a stale endpoint and live:false cannot drain while the host process has not exited", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-stale-live-process", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
	});
	f.port.setHostExited(f.binding.sessionId, false);
	f.port.attachTail = async () => {
		throw endpointStale();
	};
	f.port.status = async () => {
		throw endpointStale();
	};
	try {
		await f.manager.recover();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeDefined();
		await expect(f.manager.drainForRestart("stale-live-process-drain", 20)).resolves.toBe("timed_out");
	} finally {
		await f.manager.stop();
	}
});

test("restart drain caches only blocked probes briefly and never reuses an exempt verdict", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-cache", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
	});
	f.port.attachTail = async () => {
		throw endpointStale();
	};
	try {
		await f.manager.recover();
		await clock.advance(25);
		const status = f.port.status.bind(f.port);
		const hostExited = f.port.hostExited.bind(f.port);
		let statusReads = 0;
		let exitReads = 0;
		f.port.status = async (input) => {
			statusReads++;
			return await status(input);
		};
		f.port.hostExited = async (input) => {
			exitReads++;
			return await hostExited(input);
		};
		await expect(f.manager.drainForRestart("cached-drain", 20)).resolves.toBe("timed_out");
		await expect(f.manager.drainForRestart("cached-drain", 20)).resolves.toBe("timed_out");
		expect({ statusReads, exitReads }).toEqual({ statusReads: 1, exitReads: 1 });
		await clock.advance(250);
		f.port.setHostExited(f.binding.sessionId, true);
		await expect(f.manager.drainForRestart("cached-drain", 20)).resolves.toBe("drained");
		expect({ statusReads, exitReads }).toEqual({ statusReads: 2, exitReads: 2 });
		// No virtual time passes: an exemption must be re-proven even inside the interval.
		f.port.setHostExited(f.binding.sessionId, false);
		await expect(f.manager.drainForRestart("cached-drain", 20)).resolves.toBe("timed_out");
		expect({ statusReads, exitReads }).toEqual({ statusReads: 3, exitReads: 3 });
		// Repeated blocked iterations use the same verdict rather than spawning more probes.
		await expect(f.manager.drainForRestart("cached-drain", 20)).resolves.toBe("timed_out");
		expect({ statusReads, exitReads }).toEqual({ statusReads: 3, exitReads: 3 });
	} finally {
		await f.manager.stop();
	}
});

test("restart drain uses process exit rather than registry liveness", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-process-proof", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
	});
	f.port.attachTail = async () => {
		throw endpointStale();
	};
	try {
		await f.manager.recover();
		f.port.setHostExited(f.binding.sessionId, true);
		f.port.setSessionState(f.binding.sessionId, { live: true });
		await expect(f.manager.drainForRestart("process-proof-drain", 20)).resolves.toBe("drained");
		let livenessReads = 0;
		f.port.liveness = async () => {
			livenessReads++;
			throw endpointStale();
		};
		await expect(f.manager.drainForRestart("process-proof-drain", 20)).resolves.toBe("drained");
		expect(livenessReads).toBe(0);
	} finally {
		await f.manager.stop();
	}
});

for (const probe of ["status", "hostExited"] as const) {
	test(`a ${probe} probe still running at the drain deadline blocks the drain and frees the origin's queue`, async () => {
		const clock = new VirtualClock();
		const f = await heldOrigin(`restart-drain-deadline-${probe}`, {
			heldForMs: 11 * MINUTE,
			live: false,
			newerMessage: false,
			clock,
		});
		f.port.attachTail = async () => {
			throw endpointStale();
		};
		const release = Promise.withResolvers<void>();
		try {
			await f.manager.recover();
			const status = f.port.status.bind(f.port);
			let statusReads = 0;
			let exitReads = 0;
			let hung = 0;
			f.port.status = async (input) => {
				statusReads++;
				if (probe === "status" && hung++ === 0) await release.promise;
				return await status(input);
			};
			f.port.hostExited = async () => {
				exitReads++;
				if (probe === "hostExited" && hung++ === 0) await release.promise;
				return true;
			};
			// A hung probe is not exit evidence, and the drain returns at its own deadline.
			await expect(f.manager.drainForRestart("deadline-drain", 30)).resolves.toBe("timed_out");
			expect(probe === "status" ? statusReads : exitReads).toBe(1);
			// The origin's actor queue is free while the probe is still hung.
			await expect(
				Promise.race([f.manager.reconcile(f.originKey).then(() => "ran"), Bun.sleep(1_000).then(() => "blocked")]),
			).resolves.toBe("ran");
			// Nothing was cached from the unfinished probe: the next drain probes again.
			const before = probe === "status" ? statusReads : exitReads;
			if (probe === "status") {
				// A still-pending status read may yet record active producer evidence,
				// so restart readiness remains fenced until it settles.
				await expect(f.manager.drainForRestart("deadline-drain", 50)).resolves.toBe("timed_out");
				expect(statusReads).toBe(before);
				release.resolve();
				await Bun.sleep(0);
				// Let the blocked verdict cache expire before retrying.
				await clock.advance(MINUTE);
			}
			await expect(f.manager.drainForRestart("deadline-drain", 1_000)).resolves.toBe("drained");
			expect(probe === "status" ? statusReads : exitReads).toBe(before + 1);
		} finally {
			release.resolve();
			await f.manager.stop();
		}
	});
}

for (const probe of ["status", "hostExited"] as const) {
	test(`restart drain stops after an in-progress ${probe} probe when the manager stops`, async () => {
		const clock = new VirtualClock();
		const f = await heldOrigin(`restart-drain-stop-${probe}`, {
			heldForMs: 11 * MINUTE,
			live: false,
			newerMessage: false,
			clock,
		});
		f.port.attachTail = async () => {
			throw endpointStale();
		};
		const release = Promise.withResolvers<void>();
		let stop: Promise<void> | undefined;
		try {
			await f.manager.recover();
			const status = f.port.status.bind(f.port);
			let statusReads = 0;
			let exitReads = 0;
			f.port.status = async (input) => {
				statusReads++;
				if (probe === "status") await release.promise;
				return await status(input);
			};
			f.port.hostExited = async () => {
				exitReads++;
				if (probe === "hostExited") await release.promise;
				return true;
			};
			const drain = f.manager.drainForRestart("stop-during-probe", 1_000);
			await until(() => (probe === "status" ? statusReads : exitReads) === 1);
			stop = f.manager.stop();
			release.resolve();
			await expect(drain).resolves.toBe("stopped");
			await stop;
			expect(statusReads).toBe(1);
			expect(exitReads).toBe(probe === "status" ? 0 : 1);
		} finally {
			release.resolve();
			await (stop ?? f.manager.stop());
		}
	});
}

test("a failed escalation notice is durable and posted by the next recovery sweep, once (#686)", async () => {
	const f = await heldOrigin("notice-retry", { heldForMs: 11 * MINUTE, live: false });
	f.failNotices(1);
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		expect(f.notices).toHaveLength(0);
		expect(f.logs.some((line) => line.startsWith("persona_bind_hold_notice_failed"))).toBe(true);
		await f.manager.recover();
		expect(f.notices.map((notice) => notice.reason)).toEqual([UNRESOLVED_HOLD_ESCALATED]);
		expect(f.notices[0]!.trigger.message_id).toBe("m-held");
		await f.manager.recover();
		expect(f.notices).toHaveLength(1);
	} finally {
		await f.manager.stop();
	}
});

test("the recovery bounds reload live and fall back to their defaults (#686, #687)", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-unresolved-hold-"));
	database = await Store.open(join(home, "gateway.db"));
	const manager = new PersonaSessionManager({
		database,
		port: new HoldPort(),
		instanceId: "bounds",
		repo: join(home, "workspace"),
		busyStallMs: 120_000,
		unresolvedHoldMs: 180_000,
		onTurnStart: ({ trigger }) => ({ text: trigger.body }),
	});
	try {
		expect([manager.busyStallMs, manager.unresolvedHoldMs]).toEqual([120_000, 180_000]);
		manager.setHostLimits({ busyStallMs: 900_000, unresolvedHoldMs: 60_000 });
		expect([manager.busyStallMs, manager.unresolvedHoldMs]).toEqual([900_000, 60_000]);
		manager.setHostLimits(undefined);
		expect([manager.busyStallMs, manager.unresolvedHoldMs]).toEqual([
			DEFAULT_SESSIONS_BUSY_STALL_MS,
			DEFAULT_SESSIONS_UNRESOLVED_HOLD_MS,
		]);
	} finally {
		await manager.stop();
	}
});

test("a failed escalation notice is still posted after its turn settles with no newer message, also after a restart (#686)", async () => {
	const f = await heldOrigin("notice-orphan", { heldForMs: 11 * MINUTE, live: false, newerMessage: false });
	f.failNotices(1);
	await f.manager.recover();
	expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(true);
	expect(f.notices).toHaveLength(0);
	// The held op settles; nothing else is pending and the rotated binding has no session.
	f.port.setSessionState(f.binding.sessionId, { live: true });
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	f.port.complete(f.heldOpRef, "late answer");
	await f.manager.reconcile(f.originKey);
	await until(() => f.db.inbox.turnRow(f.heldOpRef)?.turn_state === "done");
	expect(f.db.inbox.nonterminalOrigins()).not.toContain(f.originKey);
	expect(f.db.inbox.pendingOrigins()).not.toContain(f.originKey);
	await f.manager.stop();

	const restarted = f.startManager();
	try {
		await restarted.recover();
		expect(f.notices.map((notice) => notice.reason)).toEqual([UNRESOLVED_HOLD_ESCALATED]);
		await restarted.recover();
		expect(f.notices).toHaveLength(1);
	} finally {
		await restarted.stop();
	}
});

test("retention keeps an old trigger until its escalation notice is posted, then sweeps it (#686)", async () => {
	const DAY = 24 * 60 * MINUTE;
	const f = await heldOrigin("notice-retention", { heldForMs: 31 * DAY, live: false, newerMessage: false });
	const sweep = () =>
		f.db.transaction((tx) =>
			f.db.inbox.sweep(tx, { historyCutoff: new Date(Date.now() - 30 * DAY).toISOString(), batch: 100 }),
		);
	f.failNotices(1);
	await f.manager.recover();
	expect(f.notices).toHaveLength(0);
	f.port.setSessionState(f.binding.sessionId, { live: true });
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	f.port.complete(f.heldOpRef, "late answer");
	await f.manager.reconcile(f.originKey);
	await until(() => f.db.inbox.turnRow(f.heldOpRef)?.turn_state === "done");
	// The settled trigger is past the 30-day horizon, but its notice is still owed.
	sweep();
	expect(f.db.inbox.turnRow(f.heldOpRef)).toBeDefined();
	await f.manager.recover();
	expect(f.notices.map((notice) => notice.reason)).toEqual([UNRESOLVED_HOLD_ESCALATED]);
	expect(f.logs.some((line) => line.startsWith("escalation_notice_unresolvable"))).toBe(false);
	sweep();
	expect(f.db.inbox.turnRow(f.heldOpRef)).toBeUndefined();
	await f.manager.stop();
});

/** The gateway restarted (or `/new` ran) while the turn was unresolved: its epoch is retired. */
function retireHeldEpoch(f: Awaited<ReturnType<typeof heldOrigin>>): void {
	f.db.transaction((tx) => f.db.bindings.rotateEpoch(tx, f.originKey));
	expect(f.db.bindings.getSessionRecord(f.originKey)?.epoch).toBe(1);
}

test("a retired-epoch unresolved turn past the bound is escalated once, without another rotation (#705)", async () => {
	const f = await heldOrigin("retired-escalated", { heldForMs: 11 * MINUTE, live: false });
	retireHeldEpoch(f);
	try {
		await f.manager.recover();
		await until(() => f.notices.length === 1);
		expect(f.notices[0]).toMatchObject({ originKey: f.originKey, reason: UNRESOLVED_HOLD_ESCALATED });
		expect(f.notices[0]!.trigger.message_id).toBe("m-held");
		const escalated = f.logs.filter((line) => line.startsWith("recovery_hold_escalated"));
		expect(escalated).toHaveLength(1);
		expect(escalated[0]).toContain(`opRef=${f.heldOpRef}`);
		expect(escalated[0]).toContain("epoch=0 nextEpoch=1");
		expect(f.db.bindings.getSessionRecord(f.originKey)?.epoch).toBe(1);
		// The origin already moved on: the newer message is answered there.
		await until(() => f.port.sends.length === 1);
		expect(f.port.sends[0]!.text).toContain("a newer message");
		expect(f.port.sends.some((send) => send.opRef === f.heldOpRef)).toBe(false);
		// Further sweeps and a restart never post a second notice or resend the op.
		await f.manager.recover();
		await f.manager.recover();
		await f.manager.stop();
		const restarted = f.startManager();
		try {
			await restarted.recover();
			await restarted.recover();
			expect(f.notices).toHaveLength(1);
			expect(f.logs.filter((line) => line.startsWith("recovery_hold_escalated"))).toHaveLength(1);
			expect(f.port.sendAttempts.filter((send) => send.opRef === f.heldOpRef)).toHaveLength(0);
		} finally {
			await restarted.stop();
		}
	} finally {
		await f.manager.stop();
	}
});

test("a retired-epoch unresolved turn under the bound keeps holding, with no notice (#705)", async () => {
	const f = await heldOrigin("retired-under-bound", { heldForMs: 2 * MINUTE, live: false });
	retireHeldEpoch(f);
	try {
		await f.manager.recover();
		await f.manager.recover();
		expect(f.notices).toHaveLength(0);
		expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(false);
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).toBe("bound");
	} finally {
		await f.manager.stop();
	}
});

test("a backfilled send marker does not exempt a retired unresolved turn from the bound (#705)", async () => {
	const f = await heldOrigin("retired-backfilled", { heldForMs: 11 * MINUTE, live: false });
	// Schema 39 stamps pre-upgrade rows with a non-timestamp marker.
	const raw = new Database(join(home, "gateway.db"));
	raw.exec("PRAGMA busy_timeout = 5000");
	raw.exec("UPDATE inbound_messages SET send_attempted_at = 'pre-migration-39' WHERE message_id = 'm-held'");
	raw.close();
	expect(f.db.inbox.sendAttemptedAt(f.heldOpRef)).toBe("pre-migration-39");
	retireHeldEpoch(f);
	try {
		await f.manager.recover();
		await until(() => f.notices.length === 1);
		expect(f.notices[0]!.trigger.message_id).toBe("m-held");
		expect(f.port.sendAttempts.filter((send) => send.opRef === f.heldOpRef)).toHaveLength(0);
	} finally {
		await f.manager.stop();
	}
});

test("an unchanged recovery hold is logged once across sweeps, not on every scan (#705)", async () => {
	const f = await heldOrigin("hold-log-once", { heldForMs: 2 * MINUTE, live: false });
	retireHeldEpoch(f);
	try {
		for (let sweep = 0; sweep < 5; sweep++) await f.manager.recover();
		const holds = f.logs.filter((line) => line.startsWith("recovery_hold ") && line.includes(`opRef=${f.heldOpRef}`));
		expect(holds).toHaveLength(1);
		expect(holds[0]).toContain("reason=operation_state_unknown");
	} finally {
		await f.manager.stop();
	}
});

test("an escalated hold whose session stays endpoint_stale keeps holding, read only by the per-minute sweep, also across a restart (#715)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("endpoint-stale", { heldForMs: 11 * MINUTE, live: false, clock });
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		expect(f.notices).toHaveLength(1);
		let statusReads = 0;
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			statusReads++;
			throw endpointStale();
		};
		// One simulated hour: the gateway sweep reconciles every minute and the
		// manager's own recheck/reattach timers fire as virtual time passes.
		for (let minute = 0; minute < 60; minute++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		// Broker absence is not terminal evidence: the hold stays open and durable,
		// read about once a minute rather than by the 5 s status recheck (~9/min in #715).
		expect(statusReads).toBeGreaterThanOrEqual(60);
		expect(statusReads).toBeLessThanOrEqual(64);
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).not.toBe("done");
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeDefined();
		const holds = f.logs.filter((line) => line.startsWith("recovery_hold ") && line.includes(f.heldOpRef));
		expect(holds.filter((line) => line.includes("reason=status_unavailable"))).toHaveLength(1);
		// The held request is never resent and the user is not told twice.
		expect(f.port.sends.filter((send) => send.opRef === f.heldOpRef)).toHaveLength(0);
		expect(f.notices).toHaveLength(1);
		// The newer message's own turn is untouched.
		expect(f.answers.map((answer) => answer.text).join("\n")).toContain("answer to");

		await f.manager.stop();
		const readsBeforeRestart = statusReads;
		const restarted = f.startManager();
		try {
			await restarted.recover();
			for (let minute = 0; minute < 10; minute++) {
				await clock.advance(MINUTE);
				await restarted.reconcile(f.originKey);
			}
			expect(statusReads - readsBeforeRestart).toBeLessThanOrEqual(14);
			expect(f.notices).toHaveLength(1);
			expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).not.toBe("done");
		} finally {
			await restarted.stop();
		}
	} finally {
		await f.manager.stop();
	}
});

test("an escalated hold whose status is only transiently unreadable keeps holding (#715)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("transient-stale", { heldForMs: 11 * MINUTE, live: false, clock });
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		let reads = 0;
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			reads++;
			// Every other read is a different failure: no run of session-gone reads.
			throw reads % 2 === 0 ? new Error("broker_unavailable: socket closed") : endpointStale();
		};
		for (let minute = 0; minute < 60; minute++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		// Only the per-minute sweep (plus the bounded reattach tries) reads it.
		expect(reads).toBeGreaterThanOrEqual(60);
		expect(reads).toBeLessThanOrEqual(64);
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).not.toBe("done");
	} finally {
		await f.manager.stop();
	}
});

/** Counts liveness reads of one session, the extra CLI spawn an abandonment check costs. */
function countLiveness(port: HoldPort, sessionId: string): () => number {
	let reads = 0;
	const liveness = port.liveness.bind(port);
	port.liveness = async (input) => {
		if (input.sessionId === sessionId) reads++;
		return await liveness(input);
	};
	return () => reads;
}

test("an escalated hold whose host stays not live past retiredHoldAbandonMs is parked once, never resent, re-noticed or closed, also across a restart", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-abandoned", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		expect(f.notices).toHaveLength(1);
		// The notice's delivery row was linked to the open hold until the first sweep read the ledger's
		// confirmation and stored it durably; from then on the row is ordinary history.
		const links = () => f.db.core.metaKeysInRange("escalation-notice-delivery:", "escalation-notice-delivery:\uffff");
		expect(f.db.core.metaGet(`escalation-notice-confirmed:${f.heldOpRef}`)).toBe("1");
		expect(links()).toHaveLength(0);
		let statusReads = 0;
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			statusReads++;
			throw endpointStale();
		};
		const livenessReads = countLiveness(f.port, f.binding.sessionId);
		// Inside the window the hold keeps its #715 contract: open, durable, swept once a minute.
		for (let minute = 0; minute < 60; minute++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).not.toBe("done");
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toBeDefined();
		// The window, opened by the first sweep's read, costs no liveness read per sweep.
		expect(livenessReads()).toBe(0);

		// The dead-since mark is durable: a restart does not restart the window.
		await f.manager.stop();
		const restarted = f.startManager();
		try {
			await restarted.recover();
			for (let minute = 0; minute < 61; minute++) {
				await clock.advance(MINUTE);
				await restarted.reconcile(f.originKey);
			}
			// Parked, never closed: the turn, its escalation marker, its window mark and its confirmation all stay.
			expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).not.toBe("done");
			expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
			expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toBeDefined();
			expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();
			expect(f.db.core.metaGet(`escalation-notice-confirmed:${f.heldOpRef}`)).toBe("1");
			expect(links()).toHaveLength(0);
			const parked = f.logs.filter((line) => line.startsWith("retired_hold_parked ") && line.includes(f.heldOpRef));
			expect(parked).toHaveLength(1);
			expect(parked[0]).toContain("reason=host_not_live");
			// The user was told once, at escalation; the held request is never resent.
			expect(f.notices).toHaveLength(1);
			expect(f.port.sends.filter((send) => send.opRef === f.heldOpRef)).toHaveLength(0);

			// Once parked, the sweep stops reading it every minute.
			const readsAtPark = statusReads;
			for (let minute = 0; minute < 30; minute++) {
				await clock.advance(MINUTE);
				await restarted.reconcile(f.originKey);
			}
			expect(statusReads - readsAtPark).toBeLessThanOrEqual(1);
		} finally {
			await restarted.stop();
		}
	} finally {
		await f.manager.stop();
	}
});

test("an escalated hold whose host is seen live again restarts the abandonment window", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-revived", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
	});
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			throw endpointStale();
		};
		await clock.advance(MINUTE);
		await f.manager.reconcile(f.originKey);
		const firstMark = f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`);
		expect(firstMark).toBeDefined();
		// The window closes with the host live: no proof the producer is gone.
		f.port.setSessionState(f.binding.sessionId, { live: true });
		for (let minute = 0; minute < 61; minute++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toBeUndefined();
		// Dead again: a fresh full window is required.
		f.port.setSessionState(f.binding.sessionId, { live: false });
		for (let minute = 0; minute < 30; minute++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		for (let minute = 0; minute < 32; minute++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();
		expect(f.notices).toHaveLength(1);
	} finally {
		await f.manager.stop();
	}
});

test("unanswerable liveness at the end of the abandonment window neither parks nor restarts it", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-unanswerable", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
	});
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			throw endpointStale();
		};
		await clock.advance(MINUTE);
		await f.manager.reconcile(f.originKey);
		const mark = f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`);
		expect(mark).toBeDefined();
		// A saturated broker cannot answer liveness when the window closes.
		const liveness = f.port.liveness.bind(f.port);
		let unanswerable = true;
		f.port.liveness = async (input) => {
			if (unanswerable && input.sessionId === f.binding.sessionId) throw new Error("broker_unavailable: timed out");
			return await liveness(input);
		};
		for (let minute = 0; minute < 90; minute++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toBe(mark);
		// The first answerable read that still finds the host gone closes it.
		unanswerable = false;
		await clock.advance(MINUTE);
		await f.manager.reconcile(f.originKey);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();
	} finally {
		await f.manager.stop();
	}
});

test("an in-flight status read during the abandonment window restarts it, also when relay evidence keeps the hold (#772)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-in-flight-reset", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
	});
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		let inFlight = false;
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			if (!inFlight) throw endpointStale();
			// The reattached relay stays unresponsive; only the CLI status answers (#766).
			if (input.relay) throw new RelayClosedError(f.binding.sessionId, "relay unavailable", false);
			return { operationRef: input.opRef, status: { status: "in_flight" as const }, summaryCompleted: false };
		};
		await clock.advance(MINUTE);
		await f.manager.reconcile(f.originKey);
		const firstMark = f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`);
		expect(firstMark).toBeDefined();
		// Aged relay evidence routes an in-flight read through the hold branch (#766).
		f.db.core.metaSet(`relay_unavailable:${f.heldOpRef}`, String(clock.managerOptions().now() - 20 * MINUTE));
		await clock.advance(30 * MINUTE);
		inFlight = true;
		await f.manager.reconcile(f.originKey);
		// The read did take the relay-evidence hold branch, not the readable-status path.
		expect(f.db.core.metaGet(`relay_unavailable:${f.heldOpRef}`)).toBeDefined();
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toBeUndefined();
		// Unknown again: the old mark has not come back, so a full new window is required.
		inFlight = false;
		for (let minute = 0; minute < 45; minute++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		const secondMark = f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`);
		expect(secondMark).toBeDefined();
		expect(secondMark).not.toBe(firstMark);
		for (let minute = 0; minute < 20; minute++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();
	} finally {
		await f.manager.stop();
	}
});

test("a disowned session id is not proof its host exited: the hold stays open past the window", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-disowned", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
	});
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			throw endpointStale();
		};
		await clock.advance(MINUTE);
		await f.manager.reconcile(f.originKey);
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toBeDefined();
		// The broker stops serving the id; a detached host may still be running it.
		const mark2 = f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`);
		expect(mark2).toBeDefined();
		const liveness = f.port.liveness.bind(f.port);
		f.port.liveness = async (input) =>
			input.sessionId === f.binding.sessionId ? { live: undefined, disowned: true } : await liveness(input);
		for (let minute = 0; minute < 180; minute++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toBe(mark2);
		expect(f.logs.some((line) => line.startsWith("retired_hold_parked "))).toBe(false);
	} finally {
		await f.manager.stop();
	}
});

/** Holds whose status stays endpoint_stale, so only the abandonment window can settle them. */
function staleStatus(f: { port: HoldPort; heldOpRef: string }): void {
	const status = f.port.status.bind(f.port);
	f.port.status = async (input) => {
		if (input.opRef !== f.heldOpRef) return await status(input);
		throw endpointStale();
	};
}

async function sweepMinutes(clock: VirtualClock, manager: PersonaSessionManager, originKey: string, minutes: number) {
	for (let minute = 0; minute < minutes; minute++) {
		await clock.advance(MINUTE);
		await manager.reconcile(originKey);
	}
}

test("a hold whose escalation notice the origin never confirmed is not parked; a later confirmation is kept durably", async () => {
	const clock = new VirtualClock();
	let confirmed = false;
	let asks = 0;
	const f = await heldOrigin("dead-hold-unconfirmed-notice", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
		noticeReceipt: () => {
			asks++;
			return confirmed ? "confirmed" : "unconfirmed";
		},
	});
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		staleStatus(f);
		// Queued but unconfirmed (adapter offline past the outbox TTL): the hold keeps waiting.
		await sweepMinutes(clock, f.manager, f.originKey, 180);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toBeUndefined();
		expect(asks).toBeGreaterThan(0);
		// Confirmed once: recorded, so a ledger that later prunes the row cannot undo it.
		confirmed = true;
		await sweepMinutes(clock, f.manager, f.originKey, 1);
		expect(f.db.core.metaGet(`escalation-notice-confirmed:${f.heldOpRef}`)).toBe("1");
		confirmed = false;
		await sweepMinutes(clock, f.manager, f.originKey, 61);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();
		// The parked hold keeps its durable confirmation.
		expect(f.db.core.metaGet(`escalation-notice-confirmed:${f.heldOpRef}`)).toBe("1");
	} finally {
		await f.manager.stop();
	}
});

test("a host that revived and died again inside the window is a new incarnation and restarts the window", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-new-incarnation", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
	});
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		staleStatus(f);
		await sweepMinutes(clock, f.manager, f.originKey, 1);
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toContain("linux:1001");
		// Between the two reads a new host ran the session (and may have finished
		// the op while status stayed unreadable), then exited; no read saw it live.
		f.port.setHostIncarnation(f.binding.sessionId, "linux:2002");
		await sweepMinutes(clock, f.manager, f.originKey, 61);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toContain("linux:2002");
		expect(f.logs.filter((line) => line.startsWith("retired_hold_window_restarted "))).toHaveLength(1);
		// The same dead host for a full new window closes it.
		await sweepMinutes(clock, f.manager, f.originKey, 61);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();
	} finally {
		await f.manager.stop();
	}
});

test("an activity stamp that moved inside the window restarts it, even on the same host identity", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-activity-moved", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
	});
	try {
		f.port.setActivity(f.binding.sessionId, "idle", 1_000);
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		staleStatus(f);
		await sweepMinutes(clock, f.manager, f.originKey, 1);
		f.port.setActivity(f.binding.sessionId, "idle", 2_000);
		await sweepMinutes(clock, f.manager, f.originKey, 61);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		await sweepMinutes(clock, f.manager, f.originKey, 61);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();
	} finally {
		await f.manager.stop();
	}
});

test("a not-live read without a host identity never parks the hold", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-no-incarnation", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
	});
	try {
		// The broker reports the host gone but no identity for it.
		const liveness = f.port.liveness.bind(f.port);
		f.port.liveness = async (input) =>
			input.sessionId === f.binding.sessionId ? { live: false, disowned: false } : await liveness(input);
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		staleStatus(f);
		await sweepMinutes(clock, f.manager, f.originKey, 180);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toBeUndefined();
	} finally {
		await f.manager.stop();
	}
});

test("a not-live read without an activity stamp never opens or ends the window", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-no-activity", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
	});
	try {
		// Same incarnation throughout, but inspect may report no activity stamp.
		const liveness = f.port.liveness.bind(f.port);
		let stamp: number | undefined;
		f.port.liveness = async (input) =>
			input.sessionId === f.binding.sessionId
				? {
						live: false,
						disowned: false,
						hostIncarnation: "linux:1001",
						...(stamp === undefined ? {} : { activity: { state: "idle", at: stamp } }),
					}
				: await liveness(input);
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		staleStatus(f);
		await sweepMinutes(clock, f.manager, f.originKey, 120);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toBeUndefined();
		// A stamp seen only later is not the same activity at both ends: it opens a fresh window.
		stamp = 7_000;
		await sweepMinutes(clock, f.manager, f.originKey, 2);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toContain('"activityAt":7000');
		// The stamp vanishing at the window's end proves nothing either.
		stamp = undefined;
		await sweepMinutes(clock, f.manager, f.originKey, 70);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		stamp = 7_000;
		await sweepMinutes(clock, f.manager, f.originKey, 2);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();
	} finally {
		await f.manager.stop();
	}
});

test("a notice retried after its hold settled is still posted but never relinks the settled trigger's delivery row", async () => {
	const f = await heldOrigin("dead-hold-settled-retry", { heldForMs: 11 * MINUTE, live: false });
	const links = () => f.db.core.metaKeysInRange("escalation-notice-delivery:", "escalation-notice-delivery:\uffff");
	try {
		// The adapter is offline at escalation: the durable intent stays, the hold is linked.
		f.failNotices(1);
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		expect(f.notices).toHaveLength(0);
		const intentKey = `escalation-notice:${f.originKey}#${f.heldOpRef}`;
		expect(f.db.core.metaGet(intentKey)).toBe("1");
		expect(links()).toHaveLength(1);
		// The hold settles before the retry: completion drops its link.
		f.db.transaction((tx) => f.db.inbox.turnComplete(tx, f.heldOpRef, "turn_failed"));
		for (const key of links()) f.db.core.metaDelete(key);
		// The next recovery scan (a restart) retries the notice before it looks at open turns: it posts
		// once and clears the intent, without a new link that nothing would ever remove.
		await f.manager.recover();
		await until(() => f.notices.length === 1);
		expect(f.notices[0]?.reason).toBe(UNRESOLVED_HOLD_ESCALATED);
		expect(f.db.core.metaGet(intentKey)).toBeUndefined();
		expect(links()).toHaveLength(0);
	} finally {
		await f.manager.stop();
	}
});

/** A hold told once at escalation whose ledger row is gone, with its reissue left unposted by an offline adapter. */
async function unpostedReissue(name: string) {
	const clock = new VirtualClock();
	let receipt: EscalationNoticeReceipt = "unconfirmed";
	const f = await heldOrigin(name, {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
		noticeReceipt: () => receipt,
	});
	await f.manager.recover();
	await until(() => f.port.sends.length === 1);
	expect(f.notices).toHaveLength(1);
	const status = f.port.status.bind(f.port);
	staleStatus(f);
	// The row is pruned later, while the adapter is offline: the reissue is scheduled but not posted.
	receipt = "missing";
	f.failNotices(1);
	await sweepMinutes(clock, f.manager, f.originKey, 2);
	const intentKey = `escalation-notice:${f.originKey}#${f.heldOpRef}`;
	expect(f.db.core.metaGet(intentKey)).toBe("reissue");
	expect(f.db.core.metaGet(`escalation-notice-reissued:${f.heldOpRef}`)).toBeDefined();
	expect(f.notices).toHaveLength(1);
	f.port.status = status;
	return { ...f, clock, intentKey };
}

test("a reissue left unposted by a failed retry is dropped when its hold completes with the late answer", async () => {
	const f = await unpostedReissue("reissue-then-answer");
	try {
		f.port.setSessionState(f.binding.sessionId, { live: true });
		f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
		f.port.complete(f.heldOpRef, "late answer");
		await f.manager.reconcile(f.originKey);
		await until(() => f.db.inbox.turnRow(f.heldOpRef)?.turn_state === "done");
		expect(f.db.core.metaGet(f.intentKey)).toBeUndefined();
		await f.manager.stop();
		// A restart retries pending notices first: there is nothing left to repeat after the answer.
		const restarted = f.startManager();
		try {
			await restarted.recover();
			expect(f.notices).toHaveLength(1);
		} finally {
			await restarted.stop();
		}
	} finally {
		await f.manager.stop();
	}
});

test("a reissue whose hold settled before its retry is discarded, not posted after the answer", async () => {
	const f = await unpostedReissue("reissue-then-settled");
	try {
		// The raw row update, as a crash between the completion and its clean-up would leave it.
		f.db.transaction((tx) => f.db.inbox.turnComplete(tx, f.heldOpRef, "turn_failed"));
		await f.manager.recover();
		expect(f.notices).toHaveLength(1);
		expect(f.db.core.metaGet(f.intentKey)).toBeUndefined();
		expect(
			f.logs.filter((line) => line.startsWith("escalation_notice_discarded ") && line.includes(f.heldOpRef)),
		).toHaveLength(1);
		await f.manager.recover();
		expect(f.notices).toHaveLength(1);
	} finally {
		await f.manager.stop();
	}
});

test("a dead hold whose host process is still present is never parked: broker non-liveness is not producer exit", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-process-present", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: false,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
	});
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		staleStatus(f);
		// Stable live=false, same incarnation and activity stamp, well past the window: still held.
		await sweepMinutes(clock, f.manager, f.originKey, 180);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		const kept = f.logs.filter((line) => line.startsWith("retired_hold_kept ") && line.includes(f.heldOpRef));
		expect(kept).toHaveLength(1);
		expect(kept[0]).toContain("reason=producer_exit_unproven");
		expect(f.logs.filter((line) => line.startsWith("retired_hold_parked "))).toHaveLength(0);
		// The window stays open rather than restarting: once the process is gone, the next sweep closes the hold.
		f.port.setHostExited(f.binding.sessionId, true);
		await sweepMinutes(clock, f.manager, f.originKey, 1);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();
		expect(f.logs.filter((line) => line.startsWith("retired_hold_parked "))).toHaveLength(1);
	} finally {
		await f.manager.stop();
	}
});

test("a hold whose notice row was pruned is re-noticed once under the same delivery id, then parks on confirmation", async () => {
	const clock = new VirtualClock();
	let receipt: EscalationNoticeReceipt = "missing";
	const f = await heldOrigin("dead-hold-pruned-receipt", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
		noticeReceipt: () => receipt,
	});
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		staleStatus(f);
		// The ledger has no row for the notice: it is posted once more, with an audit line, and the hold waits.
		await until(() => f.notices.length === 2);
		await sweepMinutes(clock, f.manager, f.originKey, 2);
		expect(f.notices).toHaveLength(2);
		expect(f.notices.map((notice) => notice.reason)).toEqual([UNRESOLVED_HOLD_ESCALATED, UNRESOLVED_HOLD_ESCALATED]);
		expect(
			f.logs.filter((line) => line.startsWith("escalation_notice_reissued ") && line.includes(f.heldOpRef)),
		).toHaveLength(1);
		expect(f.db.core.metaGet(`escalation-notice:${f.originKey}#${f.heldOpRef}`)).toBeUndefined();
		expect(f.db.core.metaGet(`escalation-notice-reissued:${f.heldOpRef}`)).toBeDefined();
		// A row still missing afterwards is a ledger anomaly: no third notice, no close.
		await sweepMinutes(clock, f.manager, f.originKey, 120);
		expect(f.notices).toHaveLength(2);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		// The held operation itself is never resent.
		expect(f.port.sends.filter((send) => send.opRef === f.heldOpRef)).toHaveLength(0);
		// Once the reissued notice is confirmed, the ordinary window applies.
		receipt = "confirmed";
		await sweepMinutes(clock, f.manager, f.originKey, 62);
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();
		// The reissue guard outlives the park, so a parked hold is never noticed a third time.
		expect(f.db.core.metaGet(`escalation-notice-reissued:${f.heldOpRef}`)).toBeDefined();
		expect(f.notices).toHaveLength(2);
	} finally {
		await f.manager.stop();
	}
});

test("a crash while scheduling a replacement escalation notice leaves a retryable hold (#785)", async () => {
	const clock = new VirtualClock();
	let receipt: EscalationNoticeReceipt = "unconfirmed";
	const f = await heldOrigin("dead-hold-reissue-crash", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
		noticeReceipt: () => receipt,
	});
	const originalMetaSet = f.db.core.metaSet.bind(f.db.core);
	let restarted: PersonaSessionManager | undefined;
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		expect(f.notices).toHaveLength(1);
		staleStatus(f);
		receipt = "missing";
		const reissuedKey = `escalation-notice-reissued:${f.heldOpRef}`;
		let crashed = false;
		f.db.core.metaSet = (key, value) => {
			originalMetaSet(key, value);
			if (key === reissuedKey && !crashed) {
				crashed = true;
				throw new Error("simulated crash after reissue marker");
			}
		};
		await expect(f.manager.reconcile(f.originKey)).rejects.toThrow("simulated crash after reissue marker");
		expect(crashed).toBe(true);
		f.db.core.metaSet = originalMetaSet;
		// Neither half of the reissue intent may survive the interrupted transaction.
		expect(f.db.core.metaGet(reissuedKey)).toBeUndefined();
		expect(f.db.core.metaGet(`escalation-notice:${f.originKey}#${f.heldOpRef}`)).toBeUndefined();
		await f.manager.stop();
		restarted = f.startManager();
		await restarted.recover();
		await restarted.reconcile(f.originKey);
		await until(() => f.notices.length === 2);
		expect(f.notices[1]?.reason).toBe(UNRESOLVED_HOLD_ESCALATED);
		expect(f.port.sends.filter((send) => send.opRef === f.heldOpRef)).toHaveLength(0);
	} finally {
		f.db.core.metaSet = originalMetaSet;
		await restarted?.stop();
		await f.manager.stop();
	}
});

test("a parked dead hold stays tracked, probed hourly, unparked by evidence, cadence durable across a restart", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-parked", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
	});
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		let statusReads = 0;
		let inFlight = false;
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			statusReads++;
			if (inFlight)
				return { operationRef: input.opRef, status: { status: "in_flight" as const }, summaryCompleted: false };
			throw endpointStale();
		};
		// With the window's evidence in, the hold is parked and keeps everything #718 kept.
		await sweepMinutes(clock, f.manager, f.originKey, 61);
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).not.toBe("done");
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();
		const parked = f.logs.filter((line) => line.startsWith("retired_hold_parked ") && line.includes(f.heldOpRef));
		expect(parked).toHaveLength(1);
		expect(parked[0]).toContain("reason=host_not_live");
		expect(parked[0]).toContain(`probeEveryMs=${RETIRED_HOLD_PARKED_PROBE_MS}`);
		expect(f.notices).toHaveLength(1);
		// Parked: three more hours cost three status reads, not 180.
		const atPark = statusReads;
		await sweepMinutes(clock, f.manager, f.originKey, 180);
		expect(statusReads - atPark).toBeGreaterThanOrEqual(2);
		expect(statusReads - atPark).toBeLessThanOrEqual(3);
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).not.toBe("done");

		// The probe stamp is durable: a restart does not resume per-sweep reads.
		await f.manager.stop();
		const restarted = f.startManager();
		try {
			await restarted.recover();
			const atRestart = statusReads;
			for (let minute = 0; minute < 30; minute++) {
				await clock.advance(MINUTE);
				await restarted.reconcile(f.originKey);
			}
			expect(statusReads - atRestart).toBeLessThanOrEqual(1);
			expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeDefined();

			// Readable evidence at the next hourly probe unparks the hold, and it is swept every minute again.
			inFlight = true;
			const beforeEvidence = statusReads;
			for (let minute = 0; minute < 61 && statusReads === beforeEvidence; minute++) {
				await clock.advance(MINUTE);
				await restarted.reconcile(f.originKey);
			}
			expect(statusReads).toBe(beforeEvidence + 1);
			expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
			expect(f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`)).toBeUndefined();
			expect(
				f.logs.filter((line) => line.startsWith("retired_hold_unparked ") && line.includes(f.heldOpRef)),
			).toHaveLength(1);
			const afterUnpark = statusReads;
			for (let minute = 0; minute < 5; minute++) {
				await clock.advance(MINUTE);
				await restarted.reconcile(f.originKey);
			}
			expect(statusReads - afterUnpark).toBe(5);
			expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).not.toBe("done");
		} finally {
			await restarted.stop();
		}
	} finally {
		await f.manager.stop();
	}
});

test("a reloaded sessions.retiredHoldAbandonMs applies to the live manager", async () => {
	const f = await heldOrigin("dead-hold-reload", { heldForMs: 11 * MINUTE, live: false });
	try {
		expect(f.manager.retiredHoldAbandonMs).toBe(DEFAULT_SESSIONS_RETIRED_HOLD_ABANDON_MS);
		f.manager.setHostLimits({ retiredHoldAbandonMs: 2 * 60 * MINUTE });
		expect(f.manager.retiredHoldAbandonMs).toBe(2 * 60 * MINUTE);
		f.manager.setHostLimits(undefined);
		expect(f.manager.retiredHoldAbandonMs).toBe(DEFAULT_SESSIONS_RETIRED_HOLD_ABANDON_MS);
	} finally {
		await f.manager.stop();
	}
});

test("an escalated hold whose status reads in_flight is never abandoned, even with its host not live (#772)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("dead-hold-in-flight", {
		heldForMs: 11 * MINUTE,
		live: false,
		hostExited: true,
		clock,
		retiredHoldAbandonMs: 60 * MINUTE,
	});
	try {
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			return { operationRef: input.opRef, status: { status: "in_flight" as const }, summaryCompleted: false };
		};
		for (let minute = 0; minute < 180; minute++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).not.toBe("done");
		expect(f.db.core.metaGet(`retired-hold-parked:${f.heldOpRef}`)).toBeUndefined();
		expect(f.logs.some((line) => line.startsWith("retired_hold_parked "))).toBe(false);
	} finally {
		await f.manager.stop();
	}
});

test("relay unavailable escalation measures time from the first failure, not the latest, even with frequent retries (#766)", async () => {
	const clock = new VirtualClock();
	const heldMs = 10 * MINUTE; // Hold will escalate after 10 minutes
	const f = await heldOrigin("relay-unavailable-timestamp", { heldForMs: heldMs, live: true, clock });
	// Seed accepted operation before recovery so status checks can exercise relay path (#766)
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	try {
		await f.manager.recover();

		const escalationNotices = f.notices.length;
		const status = f.port.status.bind(f.port);
		const relayUnavailableMs = 30_000; // Probe every 30 seconds to make test ~5s on darwin
		// With 11 minute duration and 30s intervals: ~22 reconciles, proving relay unavailable
		// evidence is tracked from first failure, not latest.

		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			const isRelay = input.relay !== undefined;
			if (isRelay) {
				// Simulate relay transport failure with the real error type production code recognizes
				throw new RelayClosedError(f.binding.sessionId, "relay unavailable", false);
			}
			return await status(input);
		};

		// Advance by 11 minutes with relay failures to meet the escalation threshold.
		// The relay status is probed every ~250ms at the start of reconciliation, so many retries occur.
		// Since relay failures start immediately, after 10+ minutes the relay unavailable evidence
		// will span >= 10 minutes and trigger escalation on a live host.
		for (let i = 0; i < 11; i++) {
			for (let j = 0; j < MINUTE / relayUnavailableMs; j++) {
				await clock.advance(relayUnavailableMs);
				await f.manager.reconcile(f.originKey);
			}
		}

		// Escalation must occur with exactly one notice with the right reason
		expect(f.notices.length).toBe(escalationNotices + 1);
		expect(f.notices[f.notices.length - 1]?.reason).toBe(UNRESOLVED_HOLD_ESCALATED);

		// Advance further to verify escalation does not fire again
		const noticesAfterEscalation = f.notices.length;
		for (let i = 0; i < 5; i++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}

		expect(f.notices.length).toBe(noticesAfterEscalation);
	} finally {
		await f.manager.stop();
	}
});

test("a torn relay is not retried for status until it reconnects, and the outage logs once (#969)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("relay-down-epoch", { heldForMs: MINUTE, live: true, clock });
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	try {
		await f.manager.recover();
		const handle = [...f.port.getTailHandles(f.binding.sessionId)][0] as ScriptedTailHandle | undefined;
		expect(handle).toBeDefined();
		const status = f.port.status.bind(f.port);
		let relayReads = 0;
		let cliReads = 0;
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			if (input.relay) {
				relayReads++;
				throw new RelayClosedError(f.binding.sessionId, "relay unavailable", false);
			}
			cliReads++;
			return await status(input);
		};
		const unavailableLogs = () =>
			f.logs.filter((line) => line.startsWith("status_relay_unavailable ") && line.includes(`opRef=${f.heldOpRef}`));
		for (let i = 0; i < 5; i++) {
			await clock.advance(30_000);
			await f.manager.reconcile(f.originKey);
		}
		expect(relayReads).toBe(1);
		expect(cliReads).toBeGreaterThanOrEqual(5);
		expect(unavailableLogs()).toHaveLength(1);
		// The relay evidence streak (#766) still starts at the first failure.
		expect(f.db.core.metaGet(`relay_unavailable:${f.heldOpRef}`)).toBeDefined();

		// A reconnect under a new epoch earns exactly one more relay attempt.
		handle!.reconnect();
		for (let i = 0; i < 3; i++) {
			await clock.advance(30_000);
			await f.manager.reconcile(f.originKey);
		}
		expect(relayReads).toBe(2);
		// Same streak: the tracker was never cleared, so no second log line.
		expect(unavailableLogs()).toHaveLength(1);
	} finally {
		await f.manager.stop();
	}
});

test("a timed-out relay status read is retried on the next sweep instead of skipping the epoch (#969)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("relay-down-timeout", { heldForMs: MINUTE, live: true, clock });
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	try {
		await f.manager.recover();
		const status = f.port.status.bind(f.port);
		let relayReads = 0;
		let cliReads = 0;
		let relayMode: "timeout" | "ok" = "timeout";
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			if (input.relay) {
				relayReads++;
				// A slow reply leaves the stream open: this is not a closure.
				if (relayMode === "timeout")
					throw new RelayRequestTimeoutError(f.binding.sessionId, `gw-${relayReads}`, 300_000);
				return await status(input);
			}
			cliReads++;
			return await status(input);
		};
		const trackerKey = `relay_unavailable:${f.heldOpRef}`;
		const unavailableLogs = () =>
			f.logs.filter((line) => line.startsWith("status_relay_unavailable ") && line.includes(`opRef=${f.heldOpRef}`));

		await clock.advance(30_000);
		await f.manager.reconcile(f.originKey);
		expect(relayReads).toBeGreaterThan(0);
		expect(cliReads).toBeGreaterThanOrEqual(1);
		const firstTs = f.db.core.metaGet(trackerKey);
		expect(firstTs).toBeDefined();
		expect(unavailableLogs()).toHaveLength(1);

		// A successful relay read clears the outage evidence; the next sweep probes the relay again.
		relayMode = "ok";
		const readsBeforeSuccess = relayReads;
		await clock.advance(30_000);
		await f.manager.reconcile(f.originKey);
		expect(relayReads).toBeGreaterThan(readsBeforeSuccess);
		expect(f.db.core.metaGet(trackerKey)).toBeUndefined();
		expect(unavailableLogs()).toHaveLength(1);

		// A second outage starts a fresh streak with a new timestamp and a second warning.
		relayMode = "timeout";
		const readsBeforeSecondOutage = relayReads;
		await clock.advance(30_000);
		await f.manager.reconcile(f.originKey);
		expect(relayReads).toBeGreaterThan(readsBeforeSecondOutage);
		const secondTs = f.db.core.metaGet(trackerKey);
		expect(secondTs).toBeDefined();
		expect(Number.parseInt(secondTs!, 10)).toBeGreaterThan(Number.parseInt(firstTs!, 10));
		expect(unavailableLogs()).toHaveLength(2);
	} finally {
		await f.manager.stop();
	}
});

test("a bound turn whose stream is lost without a dead notice still records relay outage evidence (#969)", async () => {
	const clock = new VirtualClock();
	const heldMs = 10 * MINUTE;
	const f = await heldOrigin("relay-stream-lost", { heldForMs: heldMs, live: true, clock });
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	try {
		await f.manager.recover();
		const trackerKey = `relay_unavailable:${f.heldOpRef}`;
		expect(f.db.core.metaGet(trackerKey)).toBeUndefined();
		const handle = [...f.port.getTailHandles(f.binding.sessionId)][0] as ScriptedTailHandle | undefined;
		expect(handle).toBeDefined();
		// The stream is gone and no reopen, lost, or dead notice arrives: the epoch is undefined.
		handle!.disconnect();
		const status = f.port.status.bind(f.port);
		let relayReads = 0;
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			if (input.relay) {
				relayReads++;
				throw new Error("relay probe without a stream");
			}
			return await status(input);
		};
		await clock.advance(30_000);
		const lostAt = clock.managerOptions().now();
		await f.manager.reconcile(f.originKey);
		// A scheduled recheck may observe the loss first; either way the streak starts before this sweep.
		const recorded = f.db.core.metaGet(trackerKey);
		expect(recorded).toBeDefined();
		expect(Number.parseInt(recorded!, 10)).toBeLessThanOrEqual(lostAt);
		expect(relayReads).toBe(0);
		expect(f.logs.filter((line) => line.startsWith("status_relay_unavailable "))).toHaveLength(1);
		// CLI in_flight alone would suppress the hold forever; the loss evidence escalates it.
		for (let i = 0; i < 11; i++) {
			for (let j = 0; j < 2; j++) {
				await clock.advance(30_000);
				await f.manager.reconcile(f.originKey);
			}
		}
		expect(f.notices).toHaveLength(1);
		expect(f.notices[0]?.reason).toBe(UNRESOLVED_HOLD_ESCALATED);
	} finally {
		await f.manager.stop();
	}
});

test("a dead relay (onRelayDead) followed only by CLI-only status probes still escalates after unresolvedHoldMs (#766)", async () => {
	const clock = new VirtualClock();
	const heldMs = 10 * MINUTE; // Hold will escalate after 10 minutes
	const f = await heldOrigin("relay-dead-escalation", { heldForMs: heldMs, live: true, clock });
	// Seed accepted operation before recovery so status checks can exercise relay path (#766)
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	try {
		await f.manager.recover();

		// Exercise the relay-death callback to set bound.detached = true (#766).
		// After onRelayDead, statusOf must record relay unavailable evidence via CLI-only probes.
		const relayHandles = f.port.getTailHandles(f.binding.sessionId);
		const handle = [...relayHandles][0] as ScriptedTailHandle | undefined;
		expect(handle).toBeDefined();
		const escalationNotices = f.notices.length;

		// Trigger the relay death callback; this sets bound.detached and records relay unavailable evidence.
		handle!.die();
		await clock.advance(0); // Let async work settle

		// After relay death, only CLI-only status probes can check the operation.
		const status = f.port.status.bind(f.port);
		const relayUnavailableMs = 30_000; // Probe every 30 seconds
		let cliProbeCount = 0;

		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			const isRelay = input.relay !== undefined;
			if (isRelay) {
				// After onRelayDead, the bound should be detached and no relay probe should happen.
				throw new Error("relay probe should not happen after onRelayDead");
			}
			cliProbeCount++;
			return await status(input);
		};

		// Advance by 11 minutes with CLI-only status probes.
		// Escalation should trigger based on relay unavailable evidence recorded at death.
		for (let i = 0; i < 11; i++) {
			for (let j = 0; j < MINUTE / relayUnavailableMs; j++) {
				await clock.advance(relayUnavailableMs);
				await f.manager.reconcile(f.originKey);
			}
		}

		// Verify CLI-only probes were used (no relay probes after death)
		expect(cliProbeCount).toBeGreaterThan(0);

		// Escalation must occur exactly once with the right reason.
		// It escalates because relay unavailable evidence is >= unresolvedHoldMs old.
		expect(f.notices.length).toBe(escalationNotices + 1);
		expect(f.notices[f.notices.length - 1]?.reason).toBe(UNRESOLVED_HOLD_ESCALATED);

		// Verify no second escalation
		const noticesAfterEscalation = f.notices.length;
		for (let i = 0; i < 5; i++) {
			await clock.advance(MINUTE);
			await f.manager.reconcile(f.originKey);
		}
		expect(f.notices.length).toBe(noticesAfterEscalation);
	} finally {
		await f.manager.stop();
	}
});

test("a held op alternating between two reasons across scans logs recovery_hold exactly once per reason (#772 regression)", async () => {
	const f = await heldOrigin("alternating-reasons", { heldForMs: 2 * MINUTE, live: true });
	try {
		// Mock status to toggle between unknown and terminal_uncertain
		let useUnknownStatus = true;
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			const result = await status(input);
			if (useUnknownStatus) {
				return { ...result, status: { status: "unknown" } };
			} else {
				return { ...result, status: { status: "terminal_ok" as const, receiptState: "unknown" as const } };
			}
		};

		// Call recover() three times: A (unknown), B (terminal_uncertain), A (unknown again)
		await f.manager.recover(); // Call 1: unknown -> logs reason A
		useUnknownStatus = false; // Switch to terminal_uncertain
		await f.manager.recover(); // Call 2: terminal_uncertain -> logs reason B (changed)
		useUnknownStatus = true; // Switch back to unknown
		await f.manager.recover(); // Call 3: unknown -> dev logs reason A (changed), HEAD doesn't (A seen before)

		// A -> B -> A logs each reason exactly once: neither re-logged on return nor suppressed.
		const holds = f.logs.filter((line) => line.startsWith("recovery_hold ") && line.includes(`opRef=${f.heldOpRef}`));
		const reasonA = holds.filter((line) => line.includes("reason=operation_state_unknown"));
		const reasonB = holds.filter((line) =>
			line.includes("reason=operation state terminal_uncertain is not decidable; do not resend, resume or recreate"),
		);
		expect(reasonA).toHaveLength(1);
		expect(reasonB).toHaveLength(1);

		// No escalation should occur since host is live and under the bound
		expect(f.notices.length).toBe(0);
	} finally {
		await f.manager.stop();
	}
});

test("a terminal_uncertain hold held past unresolvedHoldMs emits exactly one recovery_hold_escalated (#772 regression)", async () => {
	const f = await heldOrigin("terminal-uncertain-escalate", { heldForMs: 11 * MINUTE, live: false });
	try {
		// Return a status that projects to terminal_uncertain but is not status.status="unknown"
		// This tests that operation_uncertain hold escalates regardless of status (#772)
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			const result = await status(input);
			// Return terminal_ok with unknown receipt -> projects to terminal_uncertain
			// This should trigger operation_uncertain hold in decideRecovery
			return {
				...result,
				status: {
					status: "terminal_ok" as const,
					receiptState: "unknown" as const,
				},
			};
		};

		// The fix adds holdKind to RecoveryDecision, and #escalateUnresolvedHold checks for
		// operation_uncertain to enable escalation regardless of current status (#772).
		// In dev, operation_uncertain doesn't have escalation logic, so this would NOT escalate.
		// In the fix, operation_uncertain with holdKind DOES escalate.
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);

		// Verify that escalation occurred exactly once (test fails in dev, passes in fix)
		const escalations = f.notices.filter((n) => n.reason === UNRESOLVED_HOLD_ESCALATED);
		expect(escalations).toHaveLength(1);

		// Verify that exactly one recovery_hold_escalated log exists for this operation
		const escalationLogs = f.logs.filter(
			(line) => line.includes("recovery_hold_escalated") && line.includes(`opRef=${f.heldOpRef}`),
		);
		expect(escalationLogs).toHaveLength(1);
		// The evidence names the status actually read and the hold kind, not a blanket unknown.
		expect(escalationLogs[0]).toContain('evidence="status=terminal_ok holdKind=operation_uncertain live=false');
	} finally {
		await f.manager.stop();
	}
});

test("a terminal_uncertain hold persisted as escalated but not adopted before a crash is adopted again on restart (#772)", async () => {
	const f = await heldOrigin("escalated-crash-window", { heldForMs: 11 * MINUTE, live: false });
	await f.manager.stop();
	// The escalation transaction committed (fresh epoch + marker), then the process
	// died before #adoptRecoveredTurn registered the held turn.
	f.db.transaction((tx) => f.db.bindings.rotateEpoch(tx, f.originKey));
	f.db.core.metaSet(`escalated-hold:${f.heldOpRef}`, "1");
	const status = f.port.status.bind(f.port);
	let uncertain = true;
	f.port.status = async (input) => {
		const result = await status(input);
		if (input.opRef !== f.heldOpRef || !uncertain) return result;
		// terminal_ok with an unknown receipt projects to an operation_uncertain operator hold.
		return { ...result, status: { status: "terminal_ok" as const, receiptState: "unknown" as const } };
	};
	const restarted = f.startManager();
	try {
		await restarted.recover();
		expect(
			f.logs.some((line) => line.includes(`opRef=${f.heldOpRef}`) && line.includes("reason=unresolved_hold_readopted")),
		).toBe(true);
		// Re-adoption is not a second escalation: no fresh epoch, no second notice.
		expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(false);
		expect(f.db.bindings.getSessionRecord(f.originKey)?.epoch).toBe(1);
		// The held op later settles; the periodic reconcile observes the adopted
		// turn and delivers the answer the escalation notice promised.
		uncertain = false;
		f.port.setSessionState(f.binding.sessionId, { live: true });
		f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
		f.port.complete(f.heldOpRef, "late answer after crash");
		await restarted.reconcile(f.originKey);
		await until(() => f.db.inbox.turnRow(f.heldOpRef)?.turn_state === "done");
		expect(f.answers).toContainEqual({ opRef: f.heldOpRef, text: "late answer after crash" });
		expect(f.port.sendAttempts.filter((send) => send.opRef === f.heldOpRef)).toHaveLength(1);
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeUndefined();
	} finally {
		await restarted.stop();
	}
});

test("an ambiguous authority hold held past unresolvedHoldMs emits exactly one recovery_hold_escalated (#772 regression)", async () => {
	const f = await heldOrigin("ambiguous-authority-escalate", { heldForMs: 11 * MINUTE, live: false });
	try {
		// Corrupt inspect to return a mismatched sessionId, triggering ambiguous authority hold
		const inspect = f.port.inspect.bind(f.port);
		let callCount = 0;
		f.port.inspect = async (input) => {
			if (input.sessionId !== f.binding.sessionId) return await inspect(input);
			callCount++;
			const result = await inspect(input);
			// First call: return a different sessionId to trigger ambiguous authority via authority shift
			if (callCount === 1 && result) {
				return { ...result, sessionId: "mismatched-session-id" };
			}
			return result;
		};

		// Mock status to return terminal_ok (not unknown)
		// This ensures dev does NOT escalate (dev requires status="unknown" for non-bound operations)
		// But HEAD DOES escalate because holdKind="ambiguous_authority" overrides the status check (#772)
		const status = f.port.status.bind(f.port);
		f.port.status = async (input) => {
			if (input.opRef !== f.heldOpRef) return await status(input);
			const result = await status(input);
			return { ...result, status: { status: "terminal_ok" as const } };
		};

		// Dead host + ambiguous authority + status != unknown:
		// - Dev does NOT escalate because status is not "unknown" (dev's check fails)
		// - HEAD DOES escalate because ambiguous_authority holdKind overrides status check
		await f.manager.recover();
		await until(() => f.port.sends.length === 1);

		// One escalation notice with the right reason
		const escalations = f.notices.filter((n) => n.reason === UNRESOLVED_HOLD_ESCALATED);
		expect(escalations).toHaveLength(1);

		// Verify that exactly one recovery_hold_escalated log exists for this operation
		const escalationLogs = f.logs.filter(
			(line) => line.includes("recovery_hold_escalated") && line.includes(`opRef=${f.heldOpRef}`),
		);
		expect(escalationLogs).toHaveLength(1);
		expect(escalationLogs[0]).toContain('evidence="status=terminal_ok holdKind=ambiguous_authority live=false');

		// Verify no second escalation happens on next recovery
		const initialNoticeCount = f.notices.length;
		await f.manager.recover();

		const finalEscalations = f.notices.filter((n) => n.reason === UNRESOLVED_HOLD_ESCALATED);
		expect(finalEscalations).toHaveLength(1);
		expect(f.notices.length).toBe(initialNoticeCount);
	} finally {
		await f.manager.stop();
	}
});

for (const active of ["accepted", "in_flight"] as const) {
	test(`an ambiguous authority hold whose fresh status reads ${active} stays fenced past unresolvedHoldMs on a dead host (#772)`, async () => {
		const f = await heldOrigin(`ambiguous-${active}-fenced`, { heldForMs: 11 * MINUTE, live: false });
		try {
			// Every recovery scan sees the broker identity shift between its two inspects.
			const inspect = f.port.inspect.bind(f.port);
			let calls = 0;
			f.port.inspect = async (input) => {
				const result = await inspect(input);
				if (input.sessionId !== f.binding.sessionId || !result) return result;
				calls++;
				return calls % 2 === 1 ? { ...result, sessionId: "mismatched-session-id" } : result;
			};
			const status = f.port.status.bind(f.port);
			f.port.status = async (input) => {
				const result = await status(input);
				return input.opRef === f.heldOpRef ? { ...result, status: { status: active } } : result;
			};

			for (let scan = 0; scan < 3; scan++) await f.manager.recover();

			// The op may still be mutating the workspace: no rotation, no queued dispatch, no notice.
			expect(f.port.sends).toHaveLength(0);
			expect(f.db.bindings.getSessionRecord(f.originKey)?.epoch).toBe(0);
			expect(f.notices).toHaveLength(0);
			expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(false);
			expect(
				f.logs.filter(
					(line) =>
						line.startsWith("recovery_hold ") &&
						line.includes(`opRef=${f.heldOpRef}`) &&
						line.includes("reason=broker authority is ambiguous"),
				),
			).toHaveLength(1);
		} finally {
			await f.manager.stop();
		}
	});
}

for (const [label, operationRef] of [
	["a mismatched", "other-op-ref"],
	["a missing", ""],
] as const) {
	for (const kind of ["ambiguous_authority", "operation_uncertain"] as const) {
		test(`a ${kind === "operation_uncertain" ? "receipt-uncertain" : "broker-identity-shifted"} hold whose fresh terminal report carries ${label} operation identity stays fenced on a dead host (#772)`, async () => {
			const f = await heldOrigin(`${kind}-${operationRef || "missing"}-ref-fenced`, {
				heldForMs: 11 * MINUTE,
				live: false,
			});
			try {
				if (kind === "ambiguous_authority") {
					// Every recovery scan sees the broker identity shift between its two inspects.
					const inspect = f.port.inspect.bind(f.port);
					let calls = 0;
					f.port.inspect = async (input) => {
						const result = await inspect(input);
						if (input.sessionId !== f.binding.sessionId || !result) return result;
						calls++;
						return calls % 2 === 1 ? { ...result, sessionId: "mismatched-session-id" } : result;
					};
				}
				const status = f.port.status.bind(f.port);
				f.port.status = async (input) => {
					const result = await status(input);
					if (input.opRef !== f.heldOpRef) return result;
					return {
						...result,
						operationRef,
						status:
							kind === "operation_uncertain"
								? { status: "terminal_ok" as const, receiptState: "unknown" as const }
								: { status: "terminal_ok" as const },
					};
				};

				for (let scan = 0; scan < 3; scan++) await f.manager.recover();

				// A terminal report for another (or no) op says nothing about the held one:
				// no rotation, no queued dispatch, no notice.
				expect(f.port.sends).toHaveLength(0);
				expect(f.db.bindings.getSessionRecord(f.originKey)?.epoch).toBe(0);
				expect(f.notices).toHaveLength(0);
				expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(false);
			} finally {
				await f.manager.stop();
			}
		});
	}
}

/** The #859 shape: a stale escalated retired hold whose status is forever unreadable. */
function staleHold(f: Awaited<ReturnType<typeof heldOrigin>>): void {
	f.port.attachTail = async () => {
		throw endpointStale();
	};
	f.port.status = async () => {
		throw endpointStale();
	};
}

test("a stale escalated retired hold past retiredHoldAbandonMs drains and its marker stays durable (#859)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-stale-aged", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	staleHold(f);
	try {
		await f.manager.recover();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeDefined();
		expect(f.notices).toHaveLength(1);
		// The abandonment window must elapse before the drain may pass: the user
		// was told at escalation, but the fence stays inside retiredHoldAbandonMs.
		await expect(f.manager.drainForRestart("stale-aged-early-drain", 20)).resolves.toBe("timed_out");
		await expect(f.manager.cancelRestartDrain("stale-aged-early-drain")).resolves.toBe(true);
		await sweepMinutes(clock, f.manager, f.originKey, 121);
		const mark = f.db.core.metaGet(`retired-hold-dead-since:${f.heldOpRef}`);
		expect(mark).toBeDefined();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		// A send-attempted unknown hold still requires positive host-exit proof;
		// only then may the aged drain pass.
		await expect(f.manager.drainForRestart("stale-aged-drain", 20)).resolves.toBe("timed_out");
		expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
		await expect(f.manager.cancelRestartDrain("stale-aged-drain")).resolves.toBe(true);
		f.port.setHostExited(f.binding.sessionId, true);
		await expect(f.manager.drainForRestart("stale-aged-exit-drain", 20)).resolves.toBe("drained");
		// The drain exempts, it never settles: recovery must still readopt the hold
		// from its durable marker and pending trigger after the restart.
		expect(f.db.inbox.turnRow(f.heldOpRef)).toMatchObject({ state: "pending", turn_state: "bound" });
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		await f.manager.stop();
		const restarted = f.startManager();
		try {
			await restarted.recover();
			expect(f.logs.some((line) => line.includes("reason=unresolved_hold_readopted"))).toBe(true);
			// A readopted detached hold on a dead host whose status stays unreadable
			// must still exempt past its bound (the bound is durable, not per-actor).
			await expect(restarted.drainForRestart("readopted-stale-drain", 20)).resolves.toBe("drained");
			expect(f.port.sendAttempts).toHaveLength(0);
		} finally {
			await restarted.stop();
		}
	} finally {
		await f.manager.stop();
	}
});

test("an aged send-attempted unknown hold blocks drain until producer exit (#860)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-send-attempted", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	staleHold(f);
	try {
		await f.manager.recover();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		await sweepMinutes(clock, f.manager, f.originKey, 121);
		// A lost ACK may still have a live producer on a restart that kills its
		// process mid-flight: the aged exemption must require positive host exit.
		await expect(f.manager.drainForRestart("attempted-aged", 35)).resolves.toBe("timed_out");
		expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
		await expect(f.manager.cancelRestartDrain("attempted-aged")).resolves.toBe(true);
		f.port.setHostExited(f.binding.sessionId, true);
		await expect(f.manager.drainForRestart("attempted-exit", 35)).resolves.toBe("drained");
	} finally {
		await f.manager.stop();
	}
});

test("a timed-out drain names blocking holds without settling them (#859)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-report", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	staleHold(f);
	try {
		await f.manager.recover();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		await expect(f.manager.drainForRestart("reported-drain", 20)).resolves.toBe("timed_out");
		// The cancel status names the blocking origin and opRef without probing again.
		const blockers = f.manager.lastDrainBlockers;
		expect(blockers).toHaveLength(1);
		expect(blockers[0]).toMatchObject({
			originKey: f.originKey,
			opRef: f.heldOpRef,
			sessionId: f.binding.sessionId,
			escalated: true,
			wouldBlockDrain: true,
		});
		expect(blockers[0]!.heldForMs).toBeDefined();

		// The operator list shows the same hold, and a stale-status exemption is
		// not reported as drain-blocking once its bound elapsed.
		await sweepMinutes(clock, f.manager, f.originKey, 121);
		await expect(f.manager.cancelRestartDrain("reported-drain")).resolves.toBe(true);
		const { holds } = await f.manager.listHoldPage(0, 20);
		expect(holds).toHaveLength(1);
		expect(holds[0]).toMatchObject({ opRef: f.heldOpRef, escalated: true, wouldBlockDrain: true });
		f.port.setHostExited(f.binding.sessionId, true);
		await expect(f.manager.drainForRestart("aged-reported-drain", 20)).resolves.toBe("drained");

		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).not.toBe("done");
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		expect(f.port.sendAttempts.filter((send) => send.opRef === f.heldOpRef)).toHaveLength(0);
	} finally {
		await f.manager.stop();
	}
});

test("durable hold pages bound serialized data and only probe the requested page", async () => {
	const f = await heldOrigin("page", { heldForMs: 11 * MINUTE, live: false, newerMessage: false });
	staleHold(f);
	try {
		await f.manager.recover();
		for (const opRef of ["000-a", "000-b"]) {
			const originKey = `loopback/loopback/${opRef}`;
			const receivedAt = new Date().toISOString();
			f.db.transaction((tx) => {
				f.db.inbox.enqueue(tx, { messageId: opRef, originKey, originRefJson: "{}", body: "held", receivedAt });
				f.db.inbox.bindTurn(tx, {
					messageId: opRef,
					originKey,
					epoch: 0,
					opRef,
					sessionId: "s".repeat(300_000),
					dispatchedAt: receivedAt,
				});
				f.db.core.metaSet(`escalated-hold:${opRef}`, "1");
			});
		}
		let probes = 0;
		f.port.status = async () => {
			probes++;
			throw endpointStale();
		};
		const first = await f.manager.listHoldPage(0, 20);
		expect(first.holds.map((h) => h.opRef)).toEqual(["000-a"]);
		expect(first.nextOffset).toBe(1);
		expect((await f.manager.listHoldPage(1, 1)).nextOffset).toBe(2);
		expect(probes).toBe(0);
		const last = await f.manager.listHoldPage(2, 1);
		expect(last.holds.map((h) => h.opRef)).toEqual([f.heldOpRef]);
		expect(last.nextOffset).toBeUndefined();
		expect(probes).toBe(1);
	} finally {
		await f.manager.stop();
	}
});

test("a lost ACK escalated in flight still requires exit after restart and aging (#860)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("lost-ack-escalation", {
		heldForMs: 11 * MINUTE,
		live: true,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	// Dispatch m-next normally, but lose the receipt after admission.
	f.db.transaction((tx) => f.db.inbox.turnComplete(tx, f.heldOpRef, "no_delivery"));
	const opRef = personaTurnOpRef("hold-test", f.originKey, 0, "m-next");
	f.port.send = async (input) => {
		input.beforeWrite?.();
		f.port.seedAcceptedSend(input);
		throw new Error("ACK lost after admission");
	};
	const status = f.port.status.bind(f.port);
	f.port.status = async (input) => {
		if (input.relay) throw new RelayClosedError(input.sessionId, "relay unavailable", false);
		const report = await status(input);
		// Only the CLI probe that triggers escalation sees the running operation.
		if (report.status.status === "in_flight") staleHold(f);
		return report;
	};
	f.port.unknownOps.add(opRef);
	try {
		await f.manager.notifyInbound(f.originKey);
		await f.manager.reconcile(f.originKey);
		await clock.advance(11 * MINUTE);
		expect(f.db.inbox.turnRow(opRef)?.turn_state).toBe("bound");
		expect(f.db.core.metaGet(`relay_unavailable:${opRef}`)).toBeDefined();
		expect(f.db.core.metaGet(`escalated-hold:${opRef}`)).toBeUndefined();
		f.port.unknownOps.delete(opRef);
		await f.manager.reconcile(f.originKey);
		expect(f.db.inbox.turnRow(opRef)?.turn_state).toBe("bound");
		expect(f.db.core.metaGet(`escalated-hold:${opRef}`)).toBe("1");
	} finally {
		await f.manager.stop();
	}
	const restarted = f.startManager();
	try {
		await restarted.recover();
		await clock.advance(121 * MINUTE);
		await expect(restarted.drainForRestart("lost-ack", 35)).resolves.toBe("timed_out");
		await expect(restarted.cancelRestartDrain("lost-ack")).resolves.toBe(true);
		f.port.setHostExited(f.binding.sessionId, true);
		// The persisted active fence survives host exit until a matching terminal report.
		await expect(restarted.drainForRestart("lost-ack-hot-exit", 35)).resolves.toBe("timed_out");
		await expect(restarted.cancelRestartDrain("lost-ack-hot-exit")).resolves.toBe(true);
		f.port.status = async () => ({
			operationRef: opRef,
			status: { status: "terminal_ok" },
			summaryCompleted: false,
		});
		await expect(restarted.drainForRestart("lost-ack-terminal", 35)).resolves.toBe("drained");
	} finally {
		await restarted.stop();
	}
});

test("legacy accepted hold restores the active fence and requires matching terminal evidence", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("legacy-accepted", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	// Legacy recovery persisted accepted after observing a nonterminal producer
	// status, without recording the newer durable fence metadata.
	f.db.transaction((tx) => {
		expect(f.db.inbox.turnAccept(tx, f.heldOpRef)).toBe(true);
		f.db.core.metaSet(`escalated-hold:${f.heldOpRef}`, "1");
		f.db.bindings.rotateEpoch(tx, f.originKey);
	});
	staleHold(f);
	try {
		expect((await f.manager.listHoldPage(0, 1)).holds).toMatchObject([
			{ opRef: f.heldOpRef, turnState: "accepted", wouldBlockDrain: true },
		]);
		await f.manager.recover();
		expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("active");
		// A matching terminal observation plus host-exit proof is reflected in the
		// diagnostic result without clearing the durable active fence.
		f.port.status = async () => ({
			operationRef: f.heldOpRef,
			status: { status: "terminal_ok" },
			summaryCompleted: false,
		});
		f.port.setHostExited(f.binding.sessionId, true);
		expect((await f.manager.listHoldPage(0, 20)).holds[0]).toMatchObject({
			opRef: f.heldOpRef,
			wouldBlockDrain: false,
		});
		expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("active");
		f.port.setHostExited(f.binding.sessionId, false);
		await clock.advance(121 * MINUTE);
		f.port.status = async () => ({
			operationRef: f.heldOpRef,
			status: { status: "unknown" },
			summaryCompleted: false,
		});
		await expect(f.manager.drainForRestart("legacy", 35)).resolves.toBe("timed_out");
		f.port.setHostExited(f.binding.sessionId, true);
		await expect(f.manager.drainForRestart("legacy", 35)).resolves.toBe("timed_out");
		await expect(f.manager.cancelRestartDrain("legacy")).resolves.toBe(true);
		f.port.status = async () => ({
			operationRef: f.heldOpRef,
			status: { status: "terminal_ok" },
			summaryCompleted: false,
		});
		await expect(f.manager.drainForRestart("legacy", 35)).resolves.toBe("drained");
		expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("terminal");
	} finally {
		await f.manager.stop();
	}
});

for (const evidence of ["accepted", "mismatch", "pending"] as const) {
	test(`aged hold fails closed on ${evidence} evidence (#860)`, async () => {
		const clock = new VirtualClock();
		const f = await heldOrigin(`aged-${evidence}`, {
			heldForMs: 11 * MINUTE,
			live: false,
			newerMessage: false,
			clock,
			retiredHoldAbandonMs: 120 * MINUTE,
		});
		staleHold(f);
		try {
			await f.manager.recover();
			await clock.advance(121 * MINUTE);
			let probes = 0;
			f.port.status = async () => {
				probes++;
				if (evidence === "pending") return new Promise<never>(() => {});
				if (evidence === "mismatch")
					return { operationRef: "another", status: { status: "unknown" }, summaryCompleted: false };
				if (probes > 1) throw endpointStale();
				return { operationRef: f.heldOpRef, status: { status: "accepted" }, summaryCompleted: false };
			};
			await expect(f.manager.drainForRestart("probe", 35)).resolves.toBe("timed_out");
			expect(f.manager.lastDrainBlockers[0]).toMatchObject({ opRef: f.heldOpRef, wouldBlockDrain: true });
			if (evidence === "pending") expect(probes).toBe(1);
			if (evidence === "accepted") {
				expect(probes).toBeGreaterThan(1);
				expect((await f.manager.listHoldPage(0, 20)).holds[0]?.wouldBlockDrain).toBe(true);
				f.port.status = async () => ({
					operationRef: f.heldOpRef,
					status: { status: "terminal_ok" },
					summaryCompleted: true,
				});
				await expect(f.manager.drainForRestart("probe", 35)).resolves.toBe("timed_out");
				f.port.setHostExited(f.binding.sessionId, true);
				await expect(f.manager.drainForRestart("probe", 35)).resolves.toBe("drained");
			}
		} finally {
			await f.manager.stop();
		}
	});
}

test("late active evidence on an aged hold blocks an unreadable drain retry (#860)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("aged-late-active-probe", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	staleHold(f);
	try {
		await f.manager.recover();
		await clock.advance(121 * MINUTE);
		const { promise, resolve } = Promise.withResolvers<void>();
		let probes = 0;
		let completed = false;
		f.port.status = async () => {
			probes++;
			if (probes > 1) throw endpointStale();
			await promise;
			completed = true;
			return { operationRef: f.heldOpRef, status: { status: "in_flight" }, summaryCompleted: false };
		};
		await expect(f.manager.drainForRestart("late-active-first", 35)).resolves.toBe("timed_out");
		expect(probes).toBe(1);
		expect(completed).toBe(false);
		await expect(f.manager.cancelRestartDrain("late-active-first")).resolves.toBe(true);
		// An unreadable retry must not overtake the still-pending active response;
		// while it is outstanding, restarts stay fenced without a second status read.
		await expect(f.manager.drainForRestart("late-active-overlap", 35)).resolves.toBe("timed_out");
		expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
		expect(probes).toBe(1);
		await expect(f.manager.cancelRestartDrain("late-active-overlap")).resolves.toBe(true);
		resolve();
		await until(() => completed);
		const beforeRetry = probes;
		await expect(f.manager.drainForRestart("late-active-retry", 35)).resolves.toBe("timed_out");
		expect(probes).toBeGreaterThan(beforeRetry);
		expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
		expect((await f.manager.listHoldPage(0, 20)).holds[0]?.wouldBlockDrain).toBe(true);
	} finally {
		await f.manager.stop();
	}
});

test("a timed-out ops.holds probe keeps restart readiness fenced until it settles (#860)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("hold-probe-pending", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	staleHold(f);
	try {
		await f.manager.recover();
		await clock.advance(121 * MINUTE);
		const { promise, resolve } = Promise.withResolvers<void>();
		let statusCalls = 0;
		f.port.status = async () => {
			statusCalls++;
			if (statusCalls === 1) {
				await promise;
				return { operationRef: f.heldOpRef, status: { status: "in_flight" }, summaryCompleted: false };
			}
			return { operationRef: f.heldOpRef, status: { status: "unknown" }, summaryCompleted: false };
		};
		const { holds } = await f.manager.listHoldPage(0, 20);
		expect(holds[0]).toMatchObject({ opRef: f.heldOpRef, wouldBlockDrain: true });
		expect(statusCalls).toBe(1);
		// The diagnostic probe is still pending: a quick unknown report plus host exit
		// must not declare readiness while active evidence may still arrive.
		f.port.setHostExited(f.binding.sessionId, true);
		await expect(f.manager.drainForRestart("hold-probe-pending", 35)).resolves.toBe("timed_out");
		expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
		await expect(f.manager.cancelRestartDrain("hold-probe-pending")).resolves.toBe(true);
		resolve();
		await until(() => f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`) === "active");
		f.port.status = async () => ({
			operationRef: f.heldOpRef,
			status: { status: "unknown" },
			summaryCompleted: false,
		});
		await expect(f.manager.drainForRestart("hold-probe-settled", 35)).resolves.toBe("timed_out");
		expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
		await expect(f.manager.cancelRestartDrain("hold-probe-settled")).resolves.toBe(true);
	} finally {
		await f.manager.stop();
	}
});

test("restart drain blocks a durable active fence left by an unadopted recovery hold (#860)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("unadopted-active-fence", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	staleHold(f);
	try {
		f.port.status = async (input) => ({
			operationRef: input.opRef,
			status: { status: "in_flight" },
			summaryCompleted: false,
		});
		await f.manager.recover();
		expect(f.db.inbox.nonterminalTurns(f.originKey)).toHaveLength(1);
		expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("active");
		await expect(f.manager.drainForRestart("unadopted-active", 35)).resolves.toBe("timed_out");
		expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
		await expect(f.manager.cancelRestartDrain("unadopted-active")).resolves.toBe(true);
		f.port.status = async (input) => ({
			operationRef: input.opRef,
			status: { status: "terminal_ok" },
			summaryCompleted: true,
		});
		await expect(f.manager.drainForRestart("unadopted-terminal", 35)).resolves.toBe("drained");
		expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("terminal");
	} finally {
		await f.manager.stop();
	}
});

test("ordinary active recovery stamps legacy escalated holds (#860)", async () => {
	const f = await heldOrigin("legacy-active", { heldForMs: 11 * MINUTE, live: true, newerMessage: false });
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	f.db.core.metaSet(`escalated-hold:${f.heldOpRef}`, "1");
	try {
		await f.manager.recover();
		expect(Number(f.db.core.metaGet(`retired-hold-first-seen:${f.heldOpRef}`))).toBeGreaterThan(0);
	} finally {
		await f.manager.stop();
	}
});

for (const active of ["accepted", "in_flight"] as const) {
	test(`operator hold retains ${active} across inspect and endpoint failure (#860)`, async () => {
		const clock = new VirtualClock();
		const f = await heldOrigin(`operator-${active}`, {
			heldForMs: 11 * MINUTE,
			live: false,
			newerMessage: false,
			clock,
			retiredHoldAbandonMs: 120 * MINUTE,
		});
		f.db.core.metaSet(`escalated-hold:${f.heldOpRef}`, "1");
		staleHold(f);
		f.port.inspect = async () => {
			throw endpointStale();
		};
		let reads = 0;
		f.port.status = async () => {
			if (reads++) throw endpointStale();
			return { operationRef: f.heldOpRef, status: { status: active }, summaryCompleted: false };
		};
		try {
			await f.manager.recover();
			expect(f.logs).toContainEqual(expect.stringContaining("reason=unresolved_hold_readopted"));
			await clock.advance(121 * MINUTE);
			await expect(f.manager.drainForRestart("operator-drain", 35)).resolves.toBe("timed_out");
			expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
		} finally {
			await f.manager.stop();
		}
	});
}

for (const active of ["accepted", "in_flight"] as const) {
	test(`declined operator hold preserves ${active} producer evidence for aged drain (#860)`, async () => {
		const clock = new VirtualClock();
		const f = await heldOrigin(`declined-hold-${active}`, {
			heldForMs: 11 * MINUTE,
			live: false,
			newerMessage: false,
			clock,
			retiredHoldAbandonMs: 120 * MINUTE,
		});
		f.port.status = async () => ({
			operationRef: f.heldOpRef,
			status: { status: active },
			summaryCompleted: false,
		});
		f.port.attachTail = async () => {
			throw endpointStale();
		};
		try {
			await f.manager.recover();
			// Escalation reads the same active status again and declines to rotate a
			// live producer, but the observation must stay durable.
			expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeUndefined();
			expect(f.logs.some((line) => line.startsWith("recovery_hold_escalated"))).toBe(false);
			f.port.status = async () => ({
				operationRef: f.heldOpRef,
				status: { status: "unknown" },
				summaryCompleted: false,
			});
			await f.manager.recover();
			expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
			await sweepMinutes(clock, f.manager, f.originKey, 121);
			await expect(f.manager.drainForRestart("declined-hold", 35)).resolves.toBe("timed_out");
			expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
			await expect(f.manager.cancelRestartDrain("declined-hold")).resolves.toBe(true);
			f.port.setHostExited(f.binding.sessionId, true);
			await expect(f.manager.drainForRestart("declined-hold-exit", 35)).resolves.toBe("timed_out");
			await expect(f.manager.cancelRestartDrain("declined-hold-exit")).resolves.toBe(true);
			f.port.status = async () => ({
				operationRef: f.heldOpRef,
				status: { status: "terminal_ok" },
				summaryCompleted: false,
			});
			await expect(f.manager.drainForRestart("declined-hold-terminal", 35)).resolves.toBe("drained");
		} finally {
			await f.manager.stop();
		}
	});
}

for (const source of ["drain", "reconcile"] as const) {
	test(`active evidence from ${source} survives the age cutoff (#860)`, async () => {
		const clock = new VirtualClock();
		const f = await heldOrigin(`cutoff-${source}`, {
			heldForMs: 11 * MINUTE,
			live: false,
			newerMessage: false,
			clock,
			retiredHoldAbandonMs: 120 * MINUTE,
		});
		staleHold(f);
		try {
			await f.manager.recover();
			await clock.advance(119 * MINUTE);
			let reads = 0;
			f.port.status = async () => {
				reads++;
				return { operationRef: f.heldOpRef, status: { status: "in_flight" }, summaryCompleted: false };
			};
			if (source === "drain") {
				await expect(f.manager.drainForRestart("before", 35)).resolves.toBe("timed_out");
				await f.manager.cancelRestartDrain("before");
			} else {
				// Status succeeds but the relay remains detached.
				await expect(f.manager.reconcile(f.originKey)).rejects.toMatchObject({ code: "endpoint_stale" });
			}
			expect(reads).toBeGreaterThan(0);
			f.port.status = async () => {
				throw endpointStale();
			};
			await clock.advance(2 * MINUTE);
			await expect(f.manager.drainForRestart("after", 35)).resolves.toBe("timed_out");
			expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
		} finally {
			await f.manager.stop();
		}
	});
}

test("ops.holds diagnostics do not persist producer evidence that later blocks drain (#860)", async () => {
	const f = await heldOrigin("observational-holds", { heldForMs: 11 * MINUTE, live: false, newerMessage: false });
	staleHold(f);
	try {
		await f.manager.recover();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		f.port.status = async () => ({
			operationRef: f.heldOpRef,
			status: { status: "in_flight" },
			summaryCompleted: false,
		});
		const { holds } = await f.manager.listHoldPage(0, 20);
		expect(holds[0]).toMatchObject({ opRef: f.heldOpRef, wouldBlockDrain: true });
		// The diagnostic probe must preserve the only matching active observation:
		// later unknown status plus host exit cannot drain without terminal evidence.
		expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("active");
		f.port.status = async () => ({
			operationRef: f.heldOpRef,
			status: { status: "unknown" },
			summaryCompleted: false,
		});
		f.port.setHostExited(f.binding.sessionId, true);
		await expect(f.manager.drainForRestart("observational-held-after-unknown", 35)).resolves.toBe("timed_out");
		expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
		await expect(f.manager.cancelRestartDrain("observational-held-after-unknown")).resolves.toBe(true);
	} finally {
		await f.manager.stop();
	}
});

test("an aged in_flight hold is reported as blocking in both lastDrainBlockers and ops.holds (#860)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("aged-inflight-reporting", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	staleHold(f);
	try {
		await f.manager.recover();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		// First drain attempt: status unreadable, hold blocks.
		await expect(f.manager.drainForRestart("aged-inflight-report-drain", 20)).resolves.toBe("timed_out");
		// Advance past the age threshold.
		await clock.advance(121 * MINUTE);
		// Now make the status readable as in_flight (host revived).
		f.port.status = async (input) => {
			if (input.opRef === f.heldOpRef) {
				return {
					operationRef: f.heldOpRef,
					status: { status: "in_flight" as const },
					summaryCompleted: false,
				};
			}
			throw endpointStale();
		};
		// Cancel the first drain before trying again.
		expect((await f.manager.listHoldPage(0, 20)).holds[0]?.wouldBlockDrain).toBe(true);
		await expect(f.manager.cancelRestartDrain("aged-inflight-report-drain")).resolves.toBe(true);
		// Second drain attempt: status now shows in_flight (host revived).
		// Drain times out because hold still blocks (cached verdict says blocked).
		await expect(f.manager.drainForRestart("aged-inflight-report-drain-2", 20)).resolves.toBe("timed_out");
		// Verify lastDrainBlockers reports the aged in_flight hold as blocking
		const blockers = f.manager.lastDrainBlockers;
		expect(blockers).toHaveLength(1);
		expect(blockers[0]).toMatchObject({
			originKey: f.originKey,
			opRef: f.heldOpRef,
			escalated: true,
			wouldBlockDrain: true,
		});
		// Verify ops.holds also reports it as blocking (even without fresh probe)
		const { holds } = await f.manager.listHoldPage(0, 20);
		expect(holds).toHaveLength(1);
		expect(holds[0]).toMatchObject({
			opRef: f.heldOpRef,
			escalated: true,
			wouldBlockDrain: true,
		});
	} finally {
		await f.manager.stop();
	}
});

test("a fresh, live unsettled turn still blocks the restart drain past any bound (#859)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-fresh-live", {
		heldForMs: 11 * MINUTE,
		live: true,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	f.port.seedAcceptedSend({ sessionId: f.binding.sessionId, repo: "", text: "", opRef: f.heldOpRef });
	try {
		await f.manager.recover();
		// Still tracked, still readable, nothing stale about it: escalation never
		// happened and the op keeps reporting in_flight.
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeUndefined();
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).toBe("accepted");
		const drain = f.manager.drainForRestart("fresh-live-drain", 1_000);
		const outcome = await Promise.race([drain.then((value) => value), Bun.sleep(250).then(() => "pending")]);
		expect(outcome).toBe("pending");
		await expect(drain).resolves.toBe("timed_out");
		expect(f.answers).toHaveLength(0);
		expect(f.db.inbox.turnRow(f.heldOpRef)?.turn_state).toBe("accepted");
	} finally {
		await f.manager.stop();
	}
});

test("an aged escalated hold whose status is in_flight still blocks the drain (#860)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("restart-drain-aged-inflight", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	staleHold(f);
	try {
		await f.manager.recover();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		// First drain attempt: status unreadable, hold blocks.
		await expect(f.manager.drainForRestart("aged-inflight-drain", 20)).resolves.toBe("timed_out");
		// Advance past the age threshold.
		await clock.advance(121 * MINUTE);
		// Now make the status readable as in_flight (host revived).
		// Keep attachTail as failing (detached hold), but make status readable.
		f.port.status = async (input) => {
			if (input.opRef === f.heldOpRef) {
				return {
					operationRef: f.heldOpRef,
					status: { status: "in_flight" as const },
					summaryCompleted: false,
				};
			}
			throw endpointStale();
		};
		// Second drain attempt: status now shows in_flight (host revived).
		// Even though the hold is now aged, the latest probe found it in_flight (live).
		// The drain must still timeout, it cannot skip the hold just because it's old.
		await expect(f.manager.drainForRestart("aged-inflight-drain", 20)).resolves.toBe("timed_out");
		// Verify the hold is still escalated (not exempted just for being old).
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		// Verify reporting: even though aged, an in_flight hold must report as wouldBlockDrain: true
		const blockers = f.manager.lastDrainBlockers;
		expect(blockers).toHaveLength(1);
		expect(blockers[0]).toMatchObject({
			originKey: f.originKey,
			opRef: f.heldOpRef,
			escalated: true,
			wouldBlockDrain: true,
		});
		// Verify ops.holds also reports it as wouldBlockDrain: true
		const { holds } = await f.manager.listHoldPage(0, 20);
		expect(holds).toHaveLength(1);
		expect(holds[0]).toMatchObject({
			opRef: f.heldOpRef,
			escalated: true,
			wouldBlockDrain: true,
		});
	} finally {
		await f.manager.stop();
	}
});

test("legacy bound hold restores the active fence and requires matching terminal evidence (#860)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("legacy-bound-provenance", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
		provenance: false,
	});
	staleHold(f);
	try {
		await f.manager.recover();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		expect(f.db.core.metaGet(`retired-hold-activity-provenance:${f.heldOpRef}`)).toBeUndefined();
		// Base drain probes observed accepted/in-flight status without persisting
		// evidence; a legacy bound trigger must restore the active fence.
		expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("active");
		await clock.advance(121 * MINUTE);
		f.port.status = async () => ({
			operationRef: f.heldOpRef,
			status: { status: "unknown" },
			summaryCompleted: false,
		});
		await expect(f.manager.drainForRestart("legacy-bound-aged", 35)).resolves.toBe("timed_out");
		expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
		await expect(f.manager.cancelRestartDrain("legacy-bound-aged")).resolves.toBe(true);
		f.port.setHostExited(f.binding.sessionId, true);
		await expect(f.manager.drainForRestart("legacy-bound-exit", 35)).resolves.toBe("timed_out");
		await expect(f.manager.cancelRestartDrain("legacy-bound-exit")).resolves.toBe(true);
		f.port.status = async () => ({
			operationRef: f.heldOpRef,
			status: { status: "terminal_ok" },
			summaryCompleted: false,
		});
		await expect(f.manager.drainForRestart("legacy-bound-terminal", 35)).resolves.toBe("drained");
		expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("terminal");
	} finally {
		await f.manager.stop();
	}
});

for (const observed of ["accepted", "in_flight", "terminal_ok"] as const) {
	test(`fresh escalation probe persists ${observed} evidence for aged drain (#860)`, async () => {
		const clock = new VirtualClock();
		const f = await heldOrigin(`fresh-probe-${observed}`, {
			heldForMs: 11 * MINUTE,
			live: false,
			newerMessage: false,
			clock,
			retiredHoldAbandonMs: 120 * MINUTE,
		});
		let reads = 0;
		f.port.status = async () => {
			reads++;
			return {
				operationRef: f.heldOpRef,
				status: { status: reads === 1 ? "unknown" : observed },
				summaryCompleted: false,
			};
		};
		f.port.attachTail = async () => {
			throw endpointStale();
		};
		try {
			// First recovery reads unknown, then the escalation's fresh probe sees the
			// operation's evidence and declines to rotate. That evidence must persist.
			await f.manager.recover();
			expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBeUndefined();
			expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe(
				observed === "terminal_ok" ? "terminal" : "active",
			);
			f.port.status = async () => ({
				operationRef: f.heldOpRef,
				status: { status: "unknown" },
				summaryCompleted: false,
			});
			await f.manager.recover();
			expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
			await sweepMinutes(clock, f.manager, f.originKey, 121);
			await expect(f.manager.drainForRestart("fresh-probe", 35)).resolves.toBe("timed_out");
			expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
			await expect(f.manager.cancelRestartDrain("fresh-probe")).resolves.toBe(true);
			f.port.setHostExited(f.binding.sessionId, true);
			if (observed === "terminal_ok") {
				await expect(f.manager.drainForRestart("fresh-probe-exit", 35)).resolves.toBe("drained");
			} else {
				await expect(f.manager.drainForRestart("fresh-probe-active-fence", 35)).resolves.toBe("timed_out");
				expect(f.manager.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
				await expect(f.manager.cancelRestartDrain("fresh-probe-active-fence")).resolves.toBe(true);
				f.port.status = async () => ({
					operationRef: f.heldOpRef,
					status: { status: "terminal_ok" },
					summaryCompleted: false,
				});
				await expect(f.manager.drainForRestart("fresh-probe-terminal", 35)).resolves.toBe("drained");
				expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("terminal");
			}
		} finally {
			await f.manager.stop();
		}
	});
}

test("recovered hold restores the durable active fence until matching terminal evidence (#860)", async () => {
	const clock = new VirtualClock();
	const f = await heldOrigin("recovered-active-fence", {
		heldForMs: 11 * MINUTE,
		live: false,
		newerMessage: false,
		clock,
		retiredHoldAbandonMs: 120 * MINUTE,
	});
	staleHold(f);
	try {
		await f.manager.recover();
		expect(f.db.core.metaGet(`escalated-hold:${f.heldOpRef}`)).toBe("1");
		f.port.status = async () => ({
			operationRef: f.heldOpRef,
			status: { status: "in_flight" },
			summaryCompleted: false,
		});
		await expect(f.manager.drainForRestart("persist-active", 35)).resolves.toBe("timed_out");
		await expect(f.manager.cancelRestartDrain("persist-active")).resolves.toBe(true);
		expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("active");
		await f.manager.stop();
		const restarted = f.startManager();
		try {
			f.port.status = async () => ({
				operationRef: f.heldOpRef,
				status: { status: "unknown" },
				summaryCompleted: false,
			});
			await restarted.recover();
			await clock.advance(121 * MINUTE);
			f.port.setHostExited(f.binding.sessionId, true);
			await expect(restarted.drainForRestart("recovered-active-unknown", 35)).resolves.toBe("timed_out");
			expect(restarted.lastDrainBlockers[0]?.opRef).toBe(f.heldOpRef);
			await expect(restarted.cancelRestartDrain("recovered-active-unknown")).resolves.toBe(true);
			f.port.status = async () => ({
				operationRef: "another-op",
				status: { status: "terminal_ok" },
				summaryCompleted: false,
			});
			await expect(restarted.drainForRestart("recovered-active-mismatch", 35)).resolves.toBe("timed_out");
			await expect(restarted.cancelRestartDrain("recovered-active-mismatch")).resolves.toBe(true);
			expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("active");
			f.port.status = async () => ({
				operationRef: f.heldOpRef,
				status: { status: "terminal_ok" },
				summaryCompleted: false,
			});
			await expect(restarted.drainForRestart("recovered-active-terminal", 35)).resolves.toBe("drained");
			expect(f.db.core.metaGet(`retired-hold-requires-exit:${f.heldOpRef}`)).toBe("terminal");
		} finally {
			await restarted.stop();
		}
	} finally {
		await f.manager.stop();
	}
});
