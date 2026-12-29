import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { OBSERVER_SNAPSHOT_TIMEOUT_MS } from "../src/orchestrator/observer-snapshot";
import { AGENT_RUN_GRACE_MS, PersonaSessionManager } from "../src/orchestrator/persona-session";
import {
	currentSweep,
	inSweep,
	SWEEP_MAILBOX_WAIT_MS,
	sweepControl,
	sweepHandOn,
} from "../src/orchestrator/sweep-limiter";
import { TailCapacityError, type TailHandle } from "../src/orchestrator/tail-runner";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "./session-port.fake";

let home = "";
let database: Store | undefined;
let manager: PersonaSessionManager | undefined;

afterEach(async () => {
	await manager?.stop();
	database?.close();
	manager = undefined;
	database = undefined;
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
});

async function eventually(predicate: () => boolean, message: string): Promise<void> {
	for (let attempt = 0; attempt < 200; attempt++) {
		if (predicate()) return;
		await Bun.sleep(5);
	}
	expect(predicate(), message).toBe(true);
}

/**
 * Counts the CLI-shaped reads a recovery/reconciliation sweep makes through the
 * port. Like BrokerSessionPort's CLI runner, a read made in sweep scope takes the
 * sweep read slot.
 */
class CountingReadPort extends ScriptedSessionPort {
	observerSnapshot?: () => Promise<ReadonlyMap<string, number> | undefined>;
	delayMs = 0;
	/** Delay only sweep-scope reads, so a measurement isolates waiting caused by sweeps. */
	sweepOnlyDelay = false;
	inFlight = 0;
	peak = 0;
	/** Sweep-scope reads in flight; the shared read slot bound is what `sweepPeak` measures. */
	sweepInFlight = 0;
	/** Peak concurrent sweep-scope reads. Interactive reads run outside the slot by design, so `peak` is not that bound. */
	sweepPeak = 0;
	/** Holds every sweep-scope read before it starts, so a measurement can pin the sweep mid-flight. */
	sweepGate?: Promise<void>;
	readonly reads: string[] = [];
	readonly scopes: string[] = [];

	async #counted<T>(kind: string, sessionId: string, read: () => Promise<T>): Promise<T> {
		const sweep = currentSweep();
		this.scopes.push(`${kind}:${sessionId}:${sweep ? "sweep" : "interactive"}`);
		const run = async () => {
			this.reads.push(`${kind}:${sessionId}`);
			this.inFlight++;
			if (sweep) {
				this.sweepInFlight++;
				this.sweepPeak = Math.max(this.sweepPeak, this.sweepInFlight);
			}
			this.peak = Math.max(this.peak, this.inFlight);
			try {
				if (sweep && this.sweepGate) await this.sweepGate;
				if (this.delayMs > 0 && (sweep || !this.sweepOnlyDelay)) await Bun.sleep(this.delayMs);
				return await read();
			} finally {
				this.inFlight--;
				if (sweep) this.sweepInFlight--;
			}
		};
		return sweep ? await sweep.read(run) : await run();
	}

	override async inspect(input: Parameters<ScriptedSessionPort["inspect"]>[0]) {
		return await this.#counted("inspect", input.sessionId, async () => await super.inspect(input));
	}

	override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
		return await this.#counted("liveness", input.sessionId, async () => await super.liveness(input));
	}

	override async status(input: Parameters<ScriptedSessionPort["status"]>[0]) {
		if (input.relay !== undefined) return await super.status(input);
		return await this.#counted("status", input.sessionId, async () => await super.status(input));
	}

	override async runningJobs(input: Parameters<ScriptedSessionPort["runningJobs"]>[0]) {
		return await this.#counted("jobs", input.sessionId, async () => await super.runningJobs(input));
	}

	/** Grace a termination waits through after its inspect read (the real port's signal grace). */
	terminationGraceMs = 0;

	// Control operations and host termination behave like BrokerSessionPort's in a
	// sweep: control leaves the sweep scope, termination lends the turn and keeps
	// its own inspect read in scope.
	override async terminateHost(input: Parameters<ScriptedSessionPort["terminateHost"]>[0]) {
		return await sweepHandOn(async () => {
			await this.#counted("inspect", input.sessionId, async () => undefined);
			if (this.terminationGraceMs > 0) await Bun.sleep(this.terminationGraceMs);
			return await super.terminateHost(input);
		});
	}

	override async bind(input: Parameters<ScriptedSessionPort["bind"]>[0]) {
		return await sweepControl(async () => await super.bind(input));
	}

	override async send(input: Parameters<ScriptedSessionPort["send"]>[0]) {
		return await sweepControl(async () => await super.send(input));
	}

	override async steer(input: Parameters<ScriptedSessionPort["steer"]>[0]) {
		return await sweepControl(async () => await super.steer(input));
	}

	override async resume(input: Parameters<ScriptedSessionPort["resume"]>[0]) {
		return await sweepControl(async () => await super.resume(input));
	}

	override async attachTail(input: Parameters<ScriptedSessionPort["attachTail"]>[0]) {
		return await sweepControl(async () => await super.attachTail(input));
	}

	resetCounts(): void {
		this.reads.length = 0;
		this.scopes.length = 0;
		this.peak = 0;
		this.sweepPeak = 0;
	}
}

type SweepOrigin = { readonly key: string; readonly ref: Record<string, string> };

function sweepOrigin(index: number): SweepOrigin {
	const conversationId = `sweep-${index}`;
	return {
		key: `loopback/loopback/${conversationId}`,
		ref: { platform: "loopback", kind: "loopback", conversationId },
	};
}

function enqueueAt(origin: SweepOrigin, messageId: string, body: string): void {
	const accepted = database?.transaction((tx) =>
		database?.inbox.enqueue(tx, {
			messageId,
			originKey: origin.key,
			originRefJson: JSON.stringify(origin.ref),
			body,
			source: "platform",
		}),
	);
	expect(accepted).toBe(true);
}

function newManager(
	port: ScriptedSessionPort,
	extra: {
		setTimeout?: (work: () => void, delayMs: number) => unknown;
		log?: (line: string, level?: string) => void;
		brokerGeneration?: () => number;
		unresolvedHoldMs?: number;
		hostIdleRetireMs?: number;
		maxLiveHosts?: number;
		now?: () => number;
	} = {},
): PersonaSessionManager {
	return new PersonaSessionManager({
		database: database!,
		port,
		instanceId: "instance-test",
		repo: join(home, "workspace"),
		maxLiveHosts: extra.maxLiveHosts ?? 32,
		...(extra.now ? { now: extra.now } : {}),
		...(extra.brokerGeneration ? { brokerGeneration: extra.brokerGeneration } : {}),
		...(extra.unresolvedHoldMs ? { unresolvedHoldMs: extra.unresolvedHoldMs } : {}),
		...(extra.hostIdleRetireMs ? { hostIdleRetireMs: extra.hostIdleRetireMs } : {}),
		...(extra.setTimeout ? { setTimeout: extra.setTimeout, clearTimeout: () => {} } : {}),
		log: extra.log ?? (() => {}),
		onTurnStart: ({ trigger }) => ({ text: trigger.body }),
	});
}

/** Leaves one accepted, still-running turn per origin, then restarts the manager over the same store. */
async function restartWithRunningTurns(
	port: CountingReadPort,
	count: number,
	extra: Parameters<typeof newManager>[1] = {},
): Promise<SweepOrigin[]> {
	home = await mkdtemp(join(tmpdir(), "gajaeway-persona-sweep-"));
	database = await Store.open(join(home, "gateway.db"));
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	manager = newManager(port);
	const origins = Array.from({ length: count }, (_, index) => sweepOrigin(index));
	for (const origin of origins) {
		enqueueAt(origin, `running-${origin.key}`, "still running");
		await manager.notifyInbound(origin.key);
	}
	expect(port.sends).toHaveLength(count);
	await manager.stop();
	manager = newManager(port, extra);
	port.resetCounts();
	return origins;
}

function readsFor(port: CountingReadPort, sessionId: string): string[] {
	return port.reads.filter((read) => read.endsWith(`:${sessionId}`));
}

function inactiveSnapshot(ids: Iterable<string>, idleAt = 1): ReadonlyMap<string, number> {
	return new Map([...ids].map((id) => [id, idleAt]));
}

async function restartIdlePopulation(port: CountingReadPort, count = 3): Promise<SweepOrigin[]> {
	const origins = await restartWithRunningTurns(port, count);
	await manager!.recover();
	for (const send of port.sends) port.complete(send.opRef, "done");
	for (const origin of origins) await manager!.tick(origin.key);
	await eventually(
		() => port.sends.every((send) => database!.inbox.turnRow(send.opRef)?.turn_state === "done"),
		"idle turns did not settle",
	);
	for (const origin of origins)
		database!.transaction((tx) => database!.bindings.touch(tx, origin.key, JSON.stringify(origin.ref)));
	await manager!.stop();
	manager = newManager(port);
	for (const send of port.sends) port.setSessionState(send.sessionId, { live: false });
	port.resetCounts();
	return origins;
}

test("observer snapshot: one list omits idle cold reads but authorizes no lifecycle actions", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port);
	let lists = 0;
	port.observerSnapshot = async () => {
		lists++;
		return inactiveSnapshot(port.sends.map((send) => send.sessionId));
	};
	const binds = port.binds.length;
	await manager!.recover();
	expect(lists).toBe(1);
	expect(port.reads).toEqual([]);
	expect(port.closes).toEqual([]);
	expect(port.binds).toHaveLength(binds);
	expect(port.sends).toHaveLength(3);
	await manager!.recover();
	expect(lists).toBe(2);
});

test("no-op discovery observer open/close and idle recovery sweep logs are debug", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port, 2);
	const entries: Array<{ readonly line: string; readonly level?: string }> = [];
	await manager!.stop();
	manager = newManager(port, { log: (line, level) => entries.push({ line, level }) });
	port.observerSnapshot = async () => inactiveSnapshot(port.sends.map((send) => send.sessionId));
	await manager.recover();
	const open = entries.find(
		(entry) => entry.line.startsWith("agent_run_observer_open ") && entry.line.includes("reason=discovery"),
	);
	expect(open, "discovery observer was not armed").toBeDefined();
	expect(open?.level).toBe("debug");
	const closed = entries.find((entry) => entry.line.startsWith("agent_run_observer_closed "));
	expect(closed, "discovery observer was not closed").toBeDefined();
	expect(closed?.line).toContain("reason=discovery_");
	expect(closed?.level).toBe("debug");
	const sweep = entries.find((entry) => entry.line.startsWith("persona_recovery_sweep driver=recover "));
	expect(sweep, "recovery sweep did not log").toBeDefined();
	expect(sweep?.line).toContain("probes=0");
	expect(sweep?.line).toContain("deferred=0");
	expect(sweep?.level).toBe("debug");
});

test("discovery_settled observer close logs at debug", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port, 1);
	const entries: Array<{ readonly line: string; readonly level?: string }> = [];
	await manager!.stop();
	manager = newManager(port, { log: (line, level) => entries.push({ line, level }) });
	port.observerSnapshot = async () => undefined;
	await manager.recover();
	const closed = entries.find(
		(entry) => entry.line.startsWith("agent_run_observer_closed ") && entry.line.includes("reason=discovery_settled"),
	);
	expect(closed, "discovery_settled close was not logged").toBeDefined();
	expect(closed?.level).toBe("debug");
});

test("observer snapshot: missing IDs and unknown lists fall back to bounded exact reads", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port);
	port.delayMs = 5;
	port.observerSnapshot = async () => inactiveSnapshot([port.sends[0]!.sessionId]);
	await manager!.recover();
	expect(port.reads).toEqual(port.sends.slice(1).map((send) => `liveness:${send.sessionId}`));
	expect(port.peak).toBe(1);
	port.resetCounts();
	port.observerSnapshot = async () => undefined;
	await manager!.recover();
	expect(port.reads).toEqual(port.sends.map((send) => `liveness:${send.sessionId}`));
	expect(port.peak).toBe(1);
});

test("observer snapshot: broker replacement and binding epoch changes invalidate hints", async () => {
	const port = new CountingReadPort();
	const origins = await restartIdlePopulation(port);
	await manager!.stop();
	let generation = 1;
	manager = newManager(port, { brokerGeneration: () => generation });
	port.observerSnapshot = async () => {
		generation++;
		return inactiveSnapshot(port.sends.map((send) => send.sessionId));
	};
	await manager.recover();
	expect(port.reads).toHaveLength(3);
	port.resetCounts();
	port.observerSnapshot = async () => {
		database!.transaction((tx) => {
			const epoch = database!.bindings.rotateEpoch(tx, origins[0]!.key);
			database!.bindings.recordOwnedBinding(tx, {
				originKey: origins[0]!.key,
				epoch,
				sessionId: "replacement",
				repo: join(home, "workspace"),
				authority: database!.bindings.brokerAuthority()!,
			});
		});
		port.setSessionState("replacement", { live: false });
		return inactiveSnapshot([...port.sends.map((send) => send.sessionId), "replacement"]);
	};
	await manager.recover();
	// Even an inactive row for the replacement cannot use the old epoch's snapshot.
	expect(port.reads).toEqual(["liveness:replacement"]);
	expect(database!.bindings.getSessionRecord(origins[0]!.key)?.sessionId).toBe("replacement");
	expect(port.binds).toHaveLength(3);
});

test("observer snapshot: pending recovery and new inbox admission do not wait for a blocked list", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port);
	const pending = sweepOrigin(99);
	enqueueAt(pending, "pending-before-scan", "real pending turn");
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager!.recover();
	await eventually(() => listing, "snapshot did not start");
	expect(port.sends).toHaveLength(4);
	const interactive = sweepOrigin(100);
	enqueueAt(interactive, "interactive-during-scan", "hello");
	await manager!.notifyInbound(interactive.key);
	expect(port.sends).toHaveLength(5);
	gate.resolve();
	await recovering;
});

test("observer snapshot: admission during a blocked list keeps active-run discovery", async () => {
	const port = new CountingReadPort();
	const origins = await restartIdlePopulation(port, 1);
	const origin = origins[0]!;
	const sessionId = port.sends[0]!.sessionId;
	// The restarted binding still has an autonomous run active on its live host.
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	// A same-origin turn is admitted while the global snapshot is still waiting.
	enqueueAt(origin, "admitted-during-snapshot", "hello");
	await manager.notifyInbound(origin.key);
	expect(port.sends).toHaveLength(2);
	const tail = port.tailsOf(sessionId).at(-1)!;
	// The already-active autonomous run ends before that turn settles. Its
	// lifecycle event reaches the current tail, which has no observer unless
	// discovery happened before dispatch.
	tail.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(() => noticeTimers.length === 1, "autonomous run end notice was lost");
	gate.resolve();
	await recovering;
	port.complete(port.sends[1]!.opRef, "done");
	await eventually(
		() => database!.inbox.turnRow(port.sends[1]!.opRef)?.turn_state === "done",
		"admitted turn did not settle",
	);
	noticeTimers.shift()!();
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_notice_enqueued ")),
		"autonomous run end notice was not enqueued",
	);
});

test("observer snapshot: an uncorrelated end after gateway dispatch fences discovery-only completion", async () => {
	const port = new CountingReadPort();
	const origins = await restartIdlePopulation(port, 1);
	const origin = origins[0]!;
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "idle");
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	enqueueAt(origin, "dispatch-during-snapshot", "hello");
	await manager.notifyInbound(origin.key);
	expect(port.sends).toHaveLength(2);
	const tail = port.tailsOf(sessionId).at(-1)!;
	// The gateway-owned turn reuses or replaces the session relay during
	// discovery. An uncorrelated end without an observed start is not an
	// autonomous completion of an independent run.
	tail.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await Bun.sleep(10);
	expect(noticeTimers).toHaveLength(0);
	expect(logs.some((line) => line.startsWith("agent_run_autonomous_end "))).toBe(false);
	expect(database!.core.metaGet(`agent_run_pending:${origin.key}`)).toBeUndefined();
	gate.resolve();
	await recovering;
	port.complete(port.sends[1]!.opRef, "done");
	await eventually(
		() => database!.inbox.turnRow(port.sends[1]!.opRef)?.turn_state === "done",
		"admitted turn did not settle",
	);
	// Settlement arms the successor observer from a fenced window as well.
	port
		.tailsOf(sessionId)
		.at(-1)!
		.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await Bun.sleep(10);
	expect(noticeTimers).toHaveLength(0);
	expect(logs.some((line) => line.startsWith("agent_run_autonomous_end "))).toBe(false);
	expect(database!.core.metaGet(`agent_run_pending:${origin.key}`)).toBeUndefined();
	expect(logs.some((line) => line.startsWith("agent_run_notice_"))).toBe(false);
});

async function liveIdleOrigin(
	port: CountingReadPort,
	options: { maxLiveHosts: number; hostIdleRetireMs?: number; log?: (line: string) => void },
) {
	let clock = 1_000_000;
	home = await mkdtemp(join(tmpdir(), "gajaeway-persona-sweep-"));
	database = await Store.open(join(home, "gateway.db"));
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	manager = newManager(port, { ...options, now: () => clock });
	const a = sweepOrigin(0);
	enqueueAt(a, "a1", "hello");
	await manager.notifyInbound(a.key);
	const first = port.sends[0]!;
	port.complete(first.opRef, "done");
	await manager.tick(a.key);
	await eventually(
		() => database!.inbox.turnRow(first.opRef)?.turn_state === "done" && manager!.state(a.key) === "idle",
		"initial turn did not settle",
	);
	database.transaction((tx) => database!.bindings.touch(tx, a.key, JSON.stringify(a.ref)));
	// Close the settled observer's grace window; the live host stays idle with no observer.
	port.setActivity(first.sessionId, "idle");
	clock += AGENT_RUN_GRACE_MS + 1;
	await manager.sweepIdleHosts();
	return {
		a,
		first,
		advanceClock: (ms: number) => {
			clock += ms;
		},
	};
}

test("observer snapshot: capacity replacement and idle sweep skip a host with pending observer discovery", async () => {
	const port = new CountingReadPort();
	const { first, advanceClock } = await liveIdleOrigin(port, { maxLiveHosts: 1, hostIdleRetireMs: 150_000 });
	advanceClock(30_000);
	// The idle host is running an autonomous run that only exact discovery sees.
	port.setActivity(first.sessionId, "working");
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager!.recover();
	await eventually(() => listing, "snapshot did not start");
	expect(await manager!.sweepIdleHosts()).toBe(0);
	const b = sweepOrigin(1);
	enqueueAt(b, "b1", "from b");
	await manager!.notifyInbound(b.key);
	expect(port.sends).toHaveLength(1);
	expect(port.closes).toHaveLength(0);
	expect(manager!.admissionHold(b.key)).toBe("host_capacity");
	gate.resolve();
	await recovering;
	// Discovery observed the active run, keeping the host protected afterward.
	expect(port.reads).toContain(`liveness:${first.sessionId}`);
	manager!.hostFreed();
	expect(port.sends).toHaveLength(1);
	expect(port.closes).toHaveLength(0);
	expect(await manager!.sweepIdleHosts()).toBe(0);
});

test("observer snapshot: pending discovery clears so capacity replacement can retire an affirmatively idle host", async () => {
	const port = new CountingReadPort();
	const { first } = await liveIdleOrigin(port, { maxLiveHosts: 1 });
	// Idle before discovery started, so this is not an autonomous run completion.
	port.setActivity(first.sessionId, "idle", 1);
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager!.recover();
	await eventually(() => listing, "snapshot did not start");
	const b = sweepOrigin(1);
	enqueueAt(b, "b1", "from b");
	await manager!.notifyInbound(b.key);
	expect(port.sends).toHaveLength(1);
	expect(port.closes).toHaveLength(0);
	gate.resolve();
	await recovering;
	manager!.hostFreed();
	await eventually(
		() => port.sends.some((send) => send.text === "from b"),
		"capacity replacement did not dispatch after discovery settled",
	);
	expect(port.closes.map((close) => close.sessionId)).toContain(first.sessionId);
});

test("observer snapshot: stale inactive snapshot does not retire a same-session resume before exact verification", async () => {
	const port = new CountingReadPort();
	const { first, advanceClock } = await liveIdleOrigin(port, { maxLiveHosts: 1, hostIdleRetireMs: 150_000 });
	advanceClock(30_000);
	port.resetCounts();
	const staleSnapshot = inactiveSnapshot([first.sessionId], 1);
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return staleSnapshot;
	};
	const recovering = manager!.recover();
	await eventually(() => listing, "snapshot did not start");
	// A separate GJC client resumes the same session on a new host incarnation
	// while recovery is still consuming the snapshot, keeping session ID, epoch
	// and broker generation unchanged.
	port.setSessionState(first.sessionId, { live: true });
	port.setHostIncarnation(first.sessionId, "resumed-host");
	port.setActivity(first.sessionId, "working");
	gate.resolve();
	await recovering;
	// Snapshot membership skipped discovery but kept the pending fence.
	expect(readsFor(port, first.sessionId)).not.toContain(`liveness:${first.sessionId}`);
	const tailsBefore = port.tailsOf(first.sessionId).length;
	expect(await manager!.sweepIdleHosts()).toBe(0);
	// Retirement demand performs exact verification, observing the active host.
	expect(readsFor(port, first.sessionId)).toContain(`liveness:${first.sessionId}`);
	expect(port.tailsOf(first.sessionId).length).toBeGreaterThan(tailsBefore);
	expect(port.closes.map((close) => close.sessionId)).not.toContain(first.sessionId);
	advanceClock(150_000);
	expect(await manager!.sweepIdleHosts()).toBe(0);
	expect(port.closes.map((close) => close.sessionId)).not.toContain(first.sessionId);
});

test("observer snapshot: stale inactive snapshot does not let capacity replacement terminate a same-session resume", async () => {
	const port = new CountingReadPort();
	const { first } = await liveIdleOrigin(port, { maxLiveHosts: 1 });
	port.resetCounts();
	const staleSnapshot = inactiveSnapshot([first.sessionId], 1);
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return staleSnapshot;
	};
	const recovering = manager!.recover();
	await eventually(() => listing, "snapshot did not start");
	port.setSessionState(first.sessionId, { live: true });
	port.setHostIncarnation(first.sessionId, "resumed-host");
	port.setActivity(first.sessionId, "working");
	gate.resolve();
	await recovering;
	expect(readsFor(port, first.sessionId)).not.toContain(`liveness:${first.sessionId}`);
	const tailsBefore = port.tailsOf(first.sessionId).length;
	const b = sweepOrigin(1);
	enqueueAt(b, "b1", "from b");
	await manager!.notifyInbound(b.key);
	expect(manager!.admissionHold(b.key)).toBe("host_capacity");
	expect(readsFor(port, first.sessionId)).toContain(`liveness:${first.sessionId}`);
	expect(port.tailsOf(first.sessionId).length).toBeGreaterThan(tailsBefore);
	expect(port.sends).toHaveLength(1);
	expect(port.closes.map((close) => close.sessionId)).not.toContain(first.sessionId);
});

test("observer snapshot: run ending during delayed snapshot discovery keeps the autonomous-run notice", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	// The restarted binding starts with an autonomous run active on its live host.
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	// The discovery observer is attached before the global snapshot waits, so a
	// run that ends during the wait leaves a lifecycle-end event even if the
	// gateway stops before discovery resolves.
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "discovery observer was not attached before the snapshot wait").toBeDefined();
	port.setActivity(sessionId, "idle");
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	gate.resolve();
	await recovering;
	await eventually(
		() => noticeTimers.length === 1,
		"autonomous run end notice was lost during delayed snapshot discovery",
	);
	noticeTimers.shift()!();
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_notice_enqueued ")),
		"autonomous run end notice was not enqueued",
	);
});

test("observer snapshot: run ending while recovery waits on another origin keeps the autonomous-run notice", async () => {
	const port = new CountingReadPort();
	const origins = await restartIdlePopulation(port, 2);
	const sessionId = port.sends[0]!.sessionId;
	const blockSessionId = port.sends[1]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setHostIncarnation(sessionId, "host-a");
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	// One recovery unit waits on a control send while another origin's run ends.
	enqueueAt(origins[1]!, "block-recovery-cohort", "hello");
	const gate = Promise.withResolvers<void>();
	let blockingSend = false;
	const send = port.send.bind(port);
	port.send = async (input) => {
		if (input.sessionId === blockSessionId) {
			blockingSend = true;
			await gate.promise;
		}
		return await send(input);
	};
	const recovering = manager.recover();
	await eventually(() => blockingSend, "recovery cohort did not wait on the blocking origin");
	const cohortTail = port.tailsOf(sessionId).at(-1);
	port.setActivity(sessionId, "idle", Date.now());
	cohortTail?.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	gate.resolve();
	await recovering;
	expect(cohortTail, "discovery observer was not attached before waiting on another origin").toBeDefined();
	await eventually(
		() => database!.core.metaGet(`agent_run_pending:${origins[0]!.key}`) !== undefined,
		"autonomous-run end during the recovery cohort was not recorded",
	);
	await eventually(
		() => noticeTimers.length === 1,
		"autonomous-run end during the recovery cohort did not schedule its notice",
	);
	noticeTimers.shift()!();
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_notice_enqueued ")),
		"autonomous-run end notice was lost during the recovery cohort",
	);
});

test("observer snapshot: closed host after a run ends during delayed discovery keeps the autonomous-run notice", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "discovery observer was not attached before the snapshot wait").toBeDefined();
	// The autonomous run ends and its host closes before the deferred exact read.
	port.setActivity(sessionId, "idle", Date.now());
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	port.setSessionState(sessionId, { live: false });
	port.setHostExited(sessionId, true);
	gate.resolve();
	await recovering;
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_notice_enqueued ")),
		"autonomous run end notice was lost when the host closed during deferred discovery",
	);
	const enqueued = logs.findIndex((line) => line.startsWith("agent_run_notice_enqueued "));
	const closed = logs.findIndex(
		(line) => line.includes("agent_run_observer_closed") && line.includes("reason=host_terminated"),
	);
	expect(enqueued).toBeGreaterThanOrEqual(0);
	expect(closed).toBeGreaterThan(enqueued);
});

test("observer snapshot: completion during a delayed snapshot is replayed after a gateway restart", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	await manager!.stop();
	manager = newManager(port, { log: (line) => logs.push(line) });
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "observer was not attached before the snapshot wait").toBeDefined();
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(
		() => database!.core.metaGet(`agent_run_pending:${origin!.key}`) !== undefined,
		"observed autonomous end was not recorded durably",
	);
	// The gateway exits before discovery resolves. The observed end must be
	// durable enough to enqueue its notice on the next recovery.
	await manager.stop();
	gate.resolve();
	await recovering;
	manager = newManager(port, { log: (line) => logs.push(line) });
	port.observerSnapshot = async () => new Map();
	port.setActivity(sessionId, "idle");
	await manager.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(1);
});

test("observer snapshot: resumed host startup idle checkpoint is not an autonomous completion", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	port.setSessionState(sessionId, { live: true });
	port.setHostIncarnation(sessionId, "resumed-host");
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	// A resumed host registers its initial idle checkpoint after discovery began.
	port.setActivity(sessionId, "idle", Date.now());
	gate.resolve();
	await recovering;
	expect(noticeTimers).toHaveLength(0);
	expect(logs.some((line) => line.startsWith("agent_run_notice_"))).toBe(false);
	expect(database!.inbox.hasPendingAgentRunNotice(origin!.key)).toBe(false);
	expect(readsFor(port, sessionId)).toContain(`liveness:${sessionId}`);
	expect(port.tailsOf(sessionId)).toHaveLength(0);
});

test("observer snapshot: prior-host discovery start does not complete against a resumed host's idle state", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	port.setSessionState(sessionId, { live: true });
	port.setHostIncarnation(sessionId, "host-h1");
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "discovery observer was not attached before the snapshot wait").toBeDefined();
	tail!.emit({ kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false });
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_autonomous_start ")),
		"observed autonomous start was not handled",
	);
	// The same session resumes on a new host with unchanged epoch/generation and goes idle.
	port.setHostIncarnation(sessionId, "host-h2");
	port.setActivity(sessionId, "idle", Date.now());
	gate.resolve();
	await recovering;
	expect(noticeTimers).toHaveLength(0);
	expect(logs.some((line) => line.startsWith("agent_run_notice_"))).toBe(false);
	expect(database!.inbox.hasPendingAgentRunNotice(origin!.key)).toBe(false);
});

test("observer snapshot: pending completion replay defers while running jobs are active", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	await manager!.stop();
	manager = newManager(port, { log: (line) => logs.push(line) });
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "observer was not attached before the snapshot wait").toBeDefined();
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(
		() => database!.core.metaGet(`agent_run_pending:${origin!.key}`) !== undefined,
		"observed autonomous end was not recorded durably",
	);
	await manager.stop();
	gate.resolve();
	await recovering;
	// On restart, the host is idle but a background job is still active: replay
	// must retain the pending marker.
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "idle");
	port.hostJobs.set(sessionId, [{ id: "background", type: "task", label: "running" }]);
	manager = newManager(port, { log: (line) => logs.push(line) });
	port.observerSnapshot = async () => new Map();
	await manager.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(0);
	expect(logs.some((line) => line.startsWith("agent_run_notice_deferred ") && line.includes("jobs=1"))).toBe(true);
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeDefined();
	// Once the background job finishes, a later recovery replays the retained completion.
	port.hostJobs.set(sessionId, []);
	await manager.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(1);
});

test("observer snapshot: pending completion replay defers while a newer foreground run is active", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	await manager!.stop();
	manager = newManager(port, { log: (line) => logs.push(line) });
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "observer was not attached before the snapshot wait").toBeDefined();
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(
		() => database!.core.metaGet(`agent_run_pending:${origin!.key}`) !== undefined,
		"observed autonomous end was not recorded durably",
	);
	await manager.stop();
	gate.resolve();
	await recovering;
	// A later foreground run starts before the gateway exits and is still active
	// when the gateway restarts; no background jobs are running.
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	port.hostJobs.set(sessionId, []);
	manager = newManager(port, { log: (line) => logs.push(line) });
	port.observerSnapshot = async () => new Map();
	await manager.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(0);
	expect(
		logs.some((line) => line.startsWith("agent_run_notice_deferred ") && line.includes("reason=foreground_active")),
	).toBe(true);
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeDefined();
	// Unknown foreground activity is not completion evidence either.
	const liveness = port.liveness.bind(port);
	port.liveness = async () => ({ live: true, disowned: false });
	await manager.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(0);
	expect(
		logs.some((line) => line.startsWith("agent_run_notice_deferred ") && line.includes("reason=foreground_unknown")),
	).toBe(true);
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeDefined();
	port.liveness = liveness;
	// Once the foreground run finishes, a later recovery replays the retained completion.
	port.setActivity(sessionId, "idle");
	await manager.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(1);
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeUndefined();
});

test("observer snapshot: confirmed host exit without activity consumes proven snapshot completion", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const send = port.sends[0]!;
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	port.setSessionState(send.sessionId, { live: true });
	port.setHostIncarnation(send.sessionId, "host-a");
	const gate = Promise.withResolvers<void>();
	let listing = false;
	let completedAt = 0;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return inactiveSnapshot([send.sessionId], completedAt);
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	const tail = port.tailsOf(send.sessionId).at(-1);
	expect(tail, "observer was not attached before the snapshot wait").toBeDefined();
	// A same-host active observation supplies run provenance before the host
	// exits with inspect activity omitted.
	tail!.emit({ kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false });
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_autonomous_start ")),
		"observed autonomous start was not handled",
	);
	completedAt = Date.now();
	port.setSessionState(send.sessionId, { live: false });
	port.setHostExited(send.sessionId, true);
	port.liveness = async () => ({ live: false, disowned: false, hostIncarnation: "host-a" });
	gate.resolve();
	await recovering;
	expect(logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(true);
	expect(database!.inbox.hasPendingAgentRunNotice(origin!.key)).toBe(true);
});

test("observer snapshot: confirmed host exit without activity releases capacity ownership without a false notice", async () => {
	const port = new CountingReadPort();
	const logs: string[] = [];
	const { a, first } = await liveIdleOrigin(port, { maxLiveHosts: 1, log: (line) => logs.push(line) });
	expect(manager!.liveHostCount()).toBe(1);
	port.setSessionState(first.sessionId, { live: false });
	port.setHostExited(first.sessionId, true);
	port.liveness = async () => ({ live: false, disowned: false });
	port.observerSnapshot = async () => inactiveSnapshot([first.sessionId], Date.now());
	await manager!.recover();
	// The proven-exit host no longer occupies the single live-host slot,
	// while its unresolved snapshot proof stays withheld from the notice.
	expect(manager!.liveHostCount()).toBe(0);
	expect(logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(false);
	expect(database!.inbox.hasPendingAgentRunNotice(a.key)).toBe(false);
	const b = sweepOrigin(1);
	enqueueAt(b, "b1", "from b");
	await manager!.notifyInbound(b.key);
	expect(port.sends.some((send) => send.text === "from b")).toBe(true);
});

test("observer snapshot: broker liveness=false without process exit retains the capacity reservation", async () => {
	const port = new CountingReadPort();
	const { first } = await liveIdleOrigin(port, { maxLiveHosts: 1 });
	expect(manager!.liveHostCount()).toBe(1);
	port.setSessionState(first.sessionId, { live: false });
	port.liveness = async () => ({ live: false, disowned: false });
	port.observerSnapshot = async () => inactiveSnapshot([first.sessionId], Date.now());
	await manager!.recover();
	// The broker no longer reports the row live, but without OS process-exit
	// evidence the old host may still be running and holds the slot.
	expect(manager!.liveHostCount()).toBe(1);
	const b = sweepOrigin(1);
	enqueueAt(b, "b1", "from b");
	await manager!.notifyInbound(b.key);
	expect(manager!.admissionHold(b.key)).toBe("host_capacity");
	expect(port.sends.some((send) => send.text === "from b")).toBe(false);
	// Positive process-exit evidence lets a later recovery release the slot.
	port.setHostExited(first.sessionId, true);
	await manager!.recover();
	await eventually(
		() => port.sends.some((send) => send.text === "from b"),
		"capacity waiter did not dispatch after proven host exit",
	);
});

test("observer snapshot: snapshot deferral requires a confirmed discovery tail", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	let attachFailures = 1;
	const attachTail = port.attachTail.bind(port);
	port.attachTail = async (input) => {
		if (attachFailures > 0) {
			attachFailures--;
			throw new Error("scripted discovery attach failure");
		}
		return await attachTail(input);
	};
	port.observerSnapshot = async () => inactiveSnapshot([sessionId], 1);
	await manager!.recover();
	// The stale inactive hint cannot defer discovery without an attached tail.
	expect(readsFor(port, sessionId)).toContain(`liveness:${sessionId}`);
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "exact discovery did not retain completion observation").toBeDefined();
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(
		() => database!.core.metaGet(`agent_run_pending:${origin!.key}`) !== undefined,
		"autonomous end was not observed after failed discovery attach",
	);
	await eventually(() => noticeTimers.length === 1, "observed run end did not schedule its notice");
	expect(logs.some((line) => line.startsWith("agent_run_autonomous_end "))).toBe(true);
});

test("observer snapshot: disconnected discovery tail does not defer exact discovery", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return inactiveSnapshot([sessionId], 1);
	};
	const recovering = manager!.recover();
	await eventually(() => listing, "snapshot did not start");
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "observer was not attached before the snapshot wait").toBeDefined();
	tail!.disconnect();
	gate.resolve();
	await recovering;
	expect(readsFor(port, sessionId)).toContain(`liveness:${sessionId}`);
	// Exact discovery retained the active observer instead of closing it.
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(
		() => database!.core.metaGet(`agent_run_pending:${origin!.key}`) !== undefined,
		"autonomous end was not observed after the discovery tail disconnected",
	);
});

test("observer snapshot: pending completion replay does not treat session absence as process exit", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	const binding = database!.bindings.getSessionRecord(origin!.key)!;
	const logs: string[] = [];
	await manager!.stop();
	database!.core.metaSet(
		`agent_run_pending:${origin!.key}`,
		JSON.stringify([sessionId, binding.epoch, "batch-pending", Date.now()]),
	);
	manager = newManager(port, { log: (line) => logs.push(line) });
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "idle");
	port.hostJobs.set(sessionId, [{ id: "background", type: "task", label: "running" }]);
	// The broker no longer serves the id, but its orphaned host can still be running jobs.
	port.liveness = async () => ({ live: undefined, disowned: true });
	port.observerSnapshot = async () => new Map();
	await manager!.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(0);
	expect(
		logs.some((line) => line.startsWith("agent_run_notice_deferred ") && line.includes("reason=foreground_unknown")),
	).toBe(true);
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeDefined();
	// Broker not-live is also not process-exit evidence.
	port.liveness = async () => ({ live: false, disowned: false });
	await manager!.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(0);
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeDefined();
	// Positive process-exit evidence permits skipping the job check and replaying.
	port.setHostExited(sessionId, true);
	await manager!.recover();
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeUndefined();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(1);
});

test("observer snapshot: pending completion replay retains the marker when job evidence is unknown", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	await manager!.stop();
	manager = newManager(port, { log: (line) => logs.push(line) });
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "observer was not attached before the snapshot wait").toBeDefined();
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(
		() => database!.core.metaGet(`agent_run_pending:${origin!.key}`) !== undefined,
		"observed autonomous end was not recorded durably",
	);
	await manager.stop();
	gate.resolve();
	await recovering;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "idle");
	manager = newManager(port, { log: (line) => logs.push(line) });
	port.observerSnapshot = async () => new Map();
	// A failed running-job query is unknown, not an empty job list.
	port.hostJobs.set(sessionId, new Error("jobs unavailable"));
	await manager.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(0);
	expect(
		logs.some((line) => line.startsWith("agent_run_notice_deferred ") && line.includes("reason=jobs_unknown")),
	).toBe(true);
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeDefined();
	// A malformed job report is also unknown; the marker must survive it.
	port.hostJobs.delete(sessionId);
	const runningJobs = port.runningJobs.bind(port);
	port.runningJobs = async () => undefined as never;
	await manager.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(0);
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeDefined();
	// Once a valid empty job list arrives, replay proceeds and consumes the marker.
	port.runningJobs = runningJobs;
	await manager.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(1);
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeUndefined();
});

test("observer snapshot: confirmed host exit without activity preserves unproven snapshot proof for retry", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const send = port.sends[0]!;
	const logs: string[] = [];
	await manager!.stop();
	manager = newManager(port, { log: (line) => logs.push(line) });
	const gate = Promise.withResolvers<void>();
	let listing = false;
	let completedAt = 0;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return inactiveSnapshot([send.sessionId], completedAt);
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	completedAt = Date.now();
	port.setSessionState(send.sessionId, { live: false });
	port.liveness = async () => ({ live: false, disowned: false });
	gate.resolve();
	await recovering;
	expect(logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(false);
	expect(database!.inbox.hasPendingAgentRunNotice(origin!.key)).toBe(false);
	// A later exact read that supplies the omitted activity still has the
	// retained proof available to settle the pending discovery pass.
	port.liveness = async () => ({
		live: false,
		disowned: false,
		activity: { state: "idle", at: completedAt },
	});
	await manager.recover();
	expect(logs.some((line) => line.startsWith("agent_run_notice_") && !line.includes("notice_deferred"))).toBe(false);
});

test("observer snapshot: resumed work after snapshot capture is observed rather than closed as completed", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	const gate = Promise.withResolvers<void>();
	let listing = false;
	let completedAt = 0;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return inactiveSnapshot([sessionId], completedAt);
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	completedAt = Date.now();
	port.setActivity(sessionId, "idle", completedAt);
	// The same session resumes new work before the snapshot evidence is consumed.
	port.setActivity(sessionId, "working", completedAt + 1);
	gate.resolve();
	await recovering;
	expect(readsFor(port, sessionId)).toContain(`liveness:${sessionId}`);
	expect(readsFor(port, sessionId)).toContain(`jobs:${sessionId}`);
	expect(logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(false);
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "resumed work was not observed").toBeDefined();
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(() => noticeTimers.length === 1, "later autonomous-run end was not observed");
	noticeTimers.shift()!();
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_notice_enqueued ")),
		"later autonomous-run end notice was not enqueued",
	);
});

test("observer snapshot: running jobs after snapshot capture defer completion", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	const gate = Promise.withResolvers<void>();
	let listing = false;
	let completedAt = 0;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return inactiveSnapshot([sessionId], completedAt);
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	completedAt = Date.now();
	port.setActivity(sessionId, "idle", completedAt);
	port
		.tailsOf(sessionId)
		.at(-1)!
		.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	port.hostJobs.set(sessionId, [{ id: "background-job", type: "task", label: "still running" }]);
	gate.resolve();
	await recovering;
	expect(readsFor(port, sessionId)).toContain(`liveness:${sessionId}`);
	expect(readsFor(port, sessionId)).toContain(`jobs:${sessionId}`);
	expect(logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(false);
	await eventually(() => noticeTimers.length === 1, "snapshot completion did not schedule a bounded notice");
	noticeTimers.shift()!();
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_notice_deferred ")),
		"running jobs did not defer the snapshot completion notice",
	);
	expect(logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(false);
});

test("observer snapshot: an inactive snapshot still consumes completion evidence from the discovery wait", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	const gate = Promise.withResolvers<void>();
	let listing = false;
	let completedAt = 0;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return inactiveSnapshot([sessionId], completedAt);
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	// The run ends and the host closes before the snapshot reports the session
	// inactive. Its observed lifecycle end is durable even when the host exit
	// omits an exact activity stamp.
	completedAt = Date.now();
	port.setActivity(sessionId, "idle", completedAt);
	port
		.tailsOf(sessionId)
		.at(-1)!
		.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	port.setSessionState(sessionId, { live: false });
	port.setHostExited(sessionId, true);
	gate.resolve();
	await recovering;
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_notice_enqueued ")),
		"inactive snapshot skipped completion evidence from the discovery wait",
	);
	// Snapshot evidence is revalidated by an exact liveness read before completion.
	expect(readsFor(port, sessionId)).toContain(`liveness:${sessionId}`);
	expect(port.scopes).toContain(`liveness:${sessionId}:sweep`);
	const enqueued = logs.findIndex((line) => line.startsWith("agent_run_notice_enqueued "));
	const closed = logs.findIndex(
		(line) => line.includes("agent_run_observer_closed") && line.includes("reason=host_terminated"),
	);
	expect(enqueued).toBeGreaterThanOrEqual(0);
	expect(closed).toBeGreaterThan(enqueued);
});

test("observer snapshot: an older inactive hint still recovers settled owed-report host exit", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const send = port.sends[0]!;
	const binding = database!.bindings.getSessionRecord(origin!.key)!;
	const logs: string[] = [];
	await manager!.stop();
	manager = newManager(port, { log: (line) => logs.push(line) });
	database!.core.metaSet(`agent_run_owed:${origin!.key}`, JSON.stringify([send.sessionId, binding.epoch, send.opRef]));
	// The host exited while the gateway was down and the snapshot's idle stamp
	// predates this discovery pass, so it is not completion evidence.
	port.setSessionState(send.sessionId, { live: false });
	port.observerSnapshot = async () => inactiveSnapshot([send.sessionId], 1);
	await manager!.recover();
	expect(database!.core.metaGet(`agent_run_owed:${origin!.key}`)).toBeUndefined();
	expect(logs.some((line) => line.startsWith("agent_run_notice_enqueued ") && line.includes("reason=host_gone"))).toBe(
		true,
	);
	expect(readsFor(port, send.sessionId)).toContain(`liveness:${send.sessionId}`);
});

test("observer snapshot: unknown non-exclusive liveness keeps discovery pending and owes state intact", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const send = port.sends[0]!;
	const binding = database!.bindings.getSessionRecord(origin!.key)!;
	const logs: string[] = [];
	await manager!.stop();
	manager = newManager(port, { log: (line) => logs.push(line) });
	const owedKey = `agent_run_owed:${origin!.key}`;
	database!.core.metaSet(owedKey, JSON.stringify([send.sessionId, binding.epoch, send.opRef]));
	port.setSessionState(send.sessionId, { live: true });
	port.hostJobs.set(send.sessionId, [{ id: "background-job", type: "task", label: "still running" }]);
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	let idleAt = 0;
	port.liveness = async () => ({
		live: undefined,
		disowned: false,
		activity: { state: "idle", at: idleAt || 1 },
	});
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	idleAt = Date.now();
	port
		.tailsOf(send.sessionId)
		.at(-1)!
		.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	gate.resolve();
	await recovering;
	expect(logs.some((line) => line.startsWith("agent_run_notice_"))).toBe(false);
	expect(database!.core.metaGet(owedKey)).toBeDefined();
	expect(database!.inbox.hasPendingAgentRunNotice(origin!.key)).toBe(false);
	expect(port.tailsOf(send.sessionId)).toHaveLength(0);

	// Retry the same discovery window: remove the debt so only the retained
	// completion evidence can enqueue the report after confirmed host exit.
	database!.core.metaDelete(owedKey);
	await Bun.sleep(2);
	port.hostJobs.delete(send.sessionId);
	port.setSessionState(send.sessionId, { live: false });
	port.liveness = async () => ({
		live: false,
		disowned: false,
		activity: { state: "idle", at: idleAt },
	});
	port.setHostExited(send.sessionId, true);
	port.observerSnapshot = async () => new Map();
	await manager!.recover();
	expect(logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(true);
});

test("observer snapshot: same-origin dispatch does not wait behind the shared snapshot read slot", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "idle");
	let slotHeld = false;
	const slotGate = Promise.withResolvers<void>();
	// Model production's background snapshot read occupying the shared slot.
	port.observerSnapshot = async () => {
		return await manager!.sweepLimiter.read(async () => {
			slotHeld = true;
			await slotGate.promise;
			return new Map();
		});
	};
	const recovering = manager!.recover();
	await eventually(() => slotHeld, "snapshot did not hold the shared read slot");
	enqueueAt(origin!, "same-origin-during-snapshot", "hello");
	const dispatch = manager!.notifyInbound(origin!.key).then(() => "dispatched");
	const outcome = await Promise.race([dispatch, Bun.sleep(200).then(() => "blocked")]);
	slotGate.resolve();
	await Promise.all([recovering, dispatch]);
	expect(outcome).toBe("dispatched");
	expect(port.sends.some((send) => send.text === "hello")).toBe(true);
	expect(port.scopes.some((entry) => entry.startsWith("liveness:") && entry.endsWith(":interactive"))).toBe(true);
	await eventually(
		() => database!.inbox.turnRow(port.sends.at(-1)!.opRef) !== undefined,
		"same-origin dispatch did not bind the turn",
	);
});

test("observer snapshot: shared sweep-slot deadline expires and falls back to exact reads", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port, 2);
	const gate = Promise.withResolvers<void>();
	const holding = manager!.sweepLimiter.read(async () => await gate.promise);
	let snapshotEntered = false;
	let snapshotRan = false;
	port.observerSnapshot = async () => {
		snapshotEntered = true;
		try {
			return await manager!.sweepLimiter.read(async () => {
				snapshotRan = true;
				return inactiveSnapshot(port.sends.map((send) => send.sessionId));
			});
		} catch {
			return undefined;
		}
	};
	const recovering = manager!.recover();
	await eventually(() => snapshotEntered, "snapshot did not start");
	await Bun.sleep(OBSERVER_SNAPSHOT_TIMEOUT_MS + 100);
	gate.resolve();
	await holding;
	await recovering;
	expect(snapshotRan).toBe(false);
	expect(port.reads).toEqual(port.sends.map((send) => `liveness:${send.sessionId}`));
	expect(port.peak).toBe(1);
});

test("restart recovery reads one origin at a time instead of fanning out per origin", async () => {
	const port = new CountingReadPort();
	const origins = await restartWithRunningTurns(port, 6);
	port.delayMs = 5;
	await manager!.recover();
	// Every origin's authority reads ran (inspect -> status -> inspect -> liveness)...
	for (const send of port.sends) expect(readsFor(port, send.sessionId).length).toBeGreaterThanOrEqual(4);
	// ...but never two at once: the former Promise.all fan-out read every origin concurrently.
	expect(port.peak).toBe(1);
	// Recovery still adopts every running turn and resends nothing.
	expect(port.sends).toHaveLength(origins.length);
	for (const origin of origins) expect(manager!.state(origin.key)).toBe("turn-running");
});

test("recovery time is the serial read time, not a stall: 20 restarted origins", async () => {
	const port = new CountingReadPort();
	const origins = await restartWithRunningTurns(port, 20);
	port.delayMs = 10;
	const startedAt = performance.now();
	await manager!.recover();
	const elapsedMs = performance.now() - startedAt;
	for (const origin of origins) expect(manager!.state(origin.key)).toBe("turn-running");
	expect(port.peak).toBe(1);
	// Recovery cost is reads x read latency (4 authority reads plus the adopted turn's
	// reconcile per origin): at a 1s gjc CLI read, 20 origins x 5 reads ~ 100s per
	// post-restart sweep. Nothing else may wait: allow 2x scheduling slack.
	const perOrigin = port.reads.length / origins.length;
	expect(perOrigin).toBeGreaterThanOrEqual(4);
	expect(perOrigin).toBeLessThanOrEqual(6);
	// The contract's bound: 20 origins within 120 serial reads (<= 120s at a 1s gjc
	// CLI read), and no stall beyond the reads themselves.
	expect(port.reads.length).toBeLessThanOrEqual(120);
	expect(elapsedMs).toBeLessThan(port.reads.length * port.delayMs * 2 + 500);
}, 30_000);

test("overlapping recovery calls join one sweep", async () => {
	const port = new CountingReadPort();
	await restartWithRunningTurns(port, 3);
	const first = manager!.recover();
	const second = manager!.recover();
	expect(second).toBe(first);
	await first;
	// One sweep: each running turn's authority was read once (inspect -> status -> inspect -> liveness).
	for (const send of port.sends)
		expect(readsFor(port, send.sessionId).filter((read) => read.startsWith("inspect:"))).toHaveLength(2);
	// A call after the sweep settled starts a new one.
	const third = manager!.recover();
	expect(third).not.toBe(first);
	await third;
});

test("one recovery failure does not suppress admission of another origin's pending steer", async () => {
	const port = new CountingReadPort();
	const [running] = await restartWithRunningTurns(port, 1);
	await manager!.recover();
	const failing = sweepOrigin(99);
	enqueueAt(running!, "pending-steer", "steer while running");
	enqueueAt(failing, "pending-failure", "binding fails");
	const bindTurn = database!.inbox.bindTurn.bind(database!.inbox);
	database!.inbox.bindTurn = (tx, input) => {
		if (input.originKey === failing.key) throw new Error("injected inbox bind failure");
		return bindTurn(tx, input);
	};
	await expect(manager!.recover()).rejects.toThrow("injected inbox bind failure");
	expect(port.steers.some((steer) => steer.text.includes("steer while running"))).toBe(true);
	expect(database!.inbox.pendingOrigins()).toContain(failing.key);
});

test("one recovery failure still runs observer discovery and keeps the autonomous-run notice", async () => {
	const port = new CountingReadPort();
	const origins = await restartIdlePopulation(port, 1);
	const origin = origins[0]!;
	const sessionId = port.sends[0]!.sessionId;
	// The restarted binding still has an autonomous run active on its live host.
	port.setSessionState(sessionId, { live: true });
	port.setActivity(sessionId, "working");
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	const failing = sweepOrigin(99);
	enqueueAt(failing, "pending-failure", "binding fails");
	const bindTurn = database!.inbox.bindTurn.bind(database!.inbox);
	database!.inbox.bindTurn = (tx, input) => {
		if (input.originKey === failing.key) throw new Error("injected inbox bind failure");
		return bindTurn(tx, input);
	};
	await expect(manager!.recover()).rejects.toThrow("injected inbox bind failure");
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "observer discovery did not attach a tail for the recovered origin").toBeDefined();
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(() => noticeTimers.length === 1, "autonomous run end notice was lost");
	noticeTimers.shift()!();
	await eventually(
		() => logs.some((line) => line.startsWith("agent_run_notice_enqueued ")),
		"autonomous run end notice was not enqueued",
	);
});

test("observer snapshot: broker absence without process exit retains observed completions while jobs run", async () => {
	const port = new CountingReadPort();
	const origins = await restartIdlePopulation(port, 2);
	const [firstSession, secondSession] = port.sends.map((send) => send.sessionId);
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	await manager!.stop();
	manager = newManager(port, {
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	for (const sessionId of [firstSession!, secondSession!]) {
		port.setSessionState(sessionId, { live: true });
		port.setActivity(sessionId, "working");
	}
	port.observerSnapshot = async () => new Map();
	await manager!.recover();
	const firstTail = port.tailsOf(firstSession!).at(-1);
	const secondTail = port.tailsOf(secondSession!).at(-1);
	expect(firstTail, "first observer was not attached").toBeDefined();
	expect(secondTail, "second observer was not attached").toBeDefined();
	firstTail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	secondTail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	for (const origin of origins) {
		await eventually(
			() => database!.core.metaGet(`agent_run_pending:${origin.key}`) !== undefined,
			"observed autonomous end was not recorded durably",
		);
	}
	await eventually(() => noticeTimers.length === 2, "observed run ends did not schedule notices");
	for (const sessionId of [firstSession!, secondSession!])
		port.hostJobs.set(sessionId, [{ id: "background-job", type: "task", label: "still running" }]);
	// One host is missing from the broker, the other disowned; neither has OS exit proof.
	port.liveness = async ({ sessionId }) =>
		sessionId === firstSession ? { live: false, disowned: false } : { live: undefined, disowned: true };
	await manager.sweepIdleHosts();
	expect(logs.some((line) => line.startsWith("agent_run_notice_enqueued "))).toBe(false);
	for (const origin of origins) {
		expect(database!.core.metaGet(`agent_run_pending:${origin.key}`)).toBeDefined();
		expect(database!.inbox.hasPendingAgentRunNotice(origin.key)).toBe(false);
	}
	// Positive process-exit evidence lets recovery replay both retained completions.
	port.setHostExited(firstSession!, true);
	port.setHostExited(secondSession!, true);
	await manager!.recover();
	expect(logs.filter((line) => line.startsWith("agent_run_notice_enqueued "))).toHaveLength(2);
	for (const origin of origins) expect(database!.core.metaGet(`agent_run_pending:${origin.key}`)).toBeUndefined();
});

test("observer snapshot: repeated same-host starts refresh the idle completion fence", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	const logs: string[] = [];
	const noticeTimers: Array<() => void> = [];
	let clock = 1_000_000;
	await manager!.stop();
	manager = newManager(port, {
		now: () => clock,
		log: (line) => logs.push(line),
		setTimeout: (work, delayMs) => {
			if (delayMs === 3_000) {
				noticeTimers.push(work);
				return work;
			}
			return setTimeout(work, delayMs);
		},
	});
	port.setSessionState(sessionId, { live: true });
	port.setHostIncarnation(sessionId, "host-a");
	port.setActivity(sessionId, "working");
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "observer was not attached before the snapshot wait").toBeDefined();
	// Run A starts, then its end is missed. Run B starts on the same host before
	// A's idle checkpoint is visible; B's active heartbeat is still pending.
	clock = 1_000_100;
	tail!.emit({ kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false });
	await eventually(
		() => logs.filter((line) => line.startsWith("agent_run_autonomous_start ")).length === 1,
		"first start was not observed",
	);
	clock = 1_000_300;
	tail!.emit({ kind: "agent_start", rawKind: "agent_start", payload: {}, idle: false, steerEcho: false });
	await eventually(
		() => logs.filter((line) => line.startsWith("agent_run_autonomous_start ")).length === 2,
		"second start was not observed",
	);
	port.setActivity(sessionId, "idle", 1_000_200);
	gate.resolve();
	await recovering;
	// A's idle checkpoint predates B's start, so it cannot synthesize B's end.
	expect(noticeTimers).toHaveLength(0);
	expect(logs.some((line) => line.startsWith("agent_run_autonomous_end "))).toBe(false);
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeUndefined();
	// The actual end still completes normally through the live observer.
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(() => noticeTimers.length === 1, "actual run end was not observed");
	expect(logs.some((line) => line.startsWith("agent_run_autonomous_end "))).toBe(true);
	expect(database!.core.metaGet(`agent_run_pending:${origin!.key}`)).toBeDefined();
});

test("observer snapshot: prearming does not evict an active session beyond tail capacity", async () => {
	const port = new CountingReadPort();
	const origins = await restartIdlePopulation(port, 2);
	const [activeSession, idleSession] = port.sends.map((send) => send.sessionId);
	port.setSessionState(activeSession!, { live: true });
	port.setHostIncarnation(activeSession!, "host-a");
	port.setActivity(activeSession!, "working");
	port.setSessionState(idleSession!, { live: true });
	port.setActivity(idleSession!, "idle");
	const open: TailHandle[] = [];
	port.availableTailSlots = () => Math.max(0, 1 - open.length);
	const attachTail = port.attachTail.bind(port);
	port.attachTail = async (input) => {
		if (open.length >= 1) {
			if (input.priority === "passive") throw new TailCapacityError();
			const evicted = open.shift();
			await evicted?.close();
		}
		const handle = await attachTail(input);
		open.push(handle);
		const close = handle.close.bind(handle);
		handle.close = async () => {
			const index = open.indexOf(handle);
			if (index !== -1) open.splice(index, 1);
			await close();
		};
		return handle;
	};
	let lists = 0;
	port.observerSnapshot = async () => {
		lists++;
		// If a delayed snapshot had run, the already-active run would end during it.
		port.setActivity(activeSession!, "idle", Date.now());
		return new Map();
	};
	await manager!.recover();
	// Prearming cannot fit every eligible binding, so recovery uses exact probes
	// without opening a snapshot wait or evicting an observer for another origin.
	expect(lists).toBe(0);
	expect(readsFor(port, activeSession!)).toContain(`liveness:${activeSession}`);
	const tail = port.tailsOf(activeSession!).at(-1);
	expect(tail, "exact recovery did not retain the active observer").toBeDefined();
	port.setActivity(activeSession!, "idle", Date.now());
	tail!.emit({ kind: "agent_end", rawKind: "agent_end", payload: {}, idle: true, steerEcho: false });
	await eventually(
		() => database!.core.metaGet(`agent_run_pending:${origins[0]!.key}`) !== undefined,
		"active run end was lost after capacity-constrained recovery",
	);
});

test("observer snapshot: a lost discovery tail retains pending discovery on stale idle", async () => {
	const port = new CountingReadPort();
	await restartIdlePopulation(port, 1);
	const sessionId = port.sends[0]!.sessionId;
	const logs: string[] = [];
	await manager!.stop();
	manager = newManager(port, { log: (line) => logs.push(line) });
	port.setSessionState(sessionId, { live: true });
	port.setHostIncarnation(sessionId, "host-a");
	port.setActivity(sessionId, "working");
	const gate = Promise.withResolvers<void>();
	let listing = false;
	port.observerSnapshot = async () => {
		listing = true;
		await gate.promise;
		return new Map();
	};
	const recovering = manager.recover();
	await eventually(() => listing, "snapshot did not start");
	const tail = port.tailsOf(sessionId).at(-1);
	expect(tail, "observer was not attached before the snapshot wait").toBeDefined();
	await tail!.close();
	port.setActivity(sessionId, "idle", Date.now());
	gate.resolve();
	await recovering;
	// The tail was lost before exact discovery saw a stale idle host; no
	// completion evidence exists, so discovery stays pending instead of settling.
	expect(
		logs.some((line) => line.includes("agent_run_observer_closed") && line.includes("reason=discovery_settled")),
	).toBe(false);
});

test("automatic reset retains sweep scope only for retired-host reads", async () => {
	const port = new CountingReadPort();
	const [origin] = await restartWithRunningTurns(port, 1);
	await manager!.recover();
	port.complete(port.sends[0]!.opRef, "done");
	await manager!.tick(origin!.key);
	await eventually(() => manager!.state(origin!.key) === "idle", "turn did not settle");
	port.resetCounts();
	await manager!.sweepLimiter.run(async () => await manager!.reset(origin!.key, JSON.stringify(origin!.ref)));
	expect(port.scopes).toContain(`jobs:${port.sends[0]!.sessionId}:sweep`);
	expect(port.scopes).toContain(`inspect:${port.sends[0]!.sessionId}:sweep`);
});

test("a message for an origin the sweep has not reached is admitted without waiting for the sweep", async () => {
	const port = new CountingReadPort();
	await restartWithRunningTurns(port, 4);
	// Pin the sweep on its first read: admission must not queue behind it.
	const gate = Promise.withResolvers<void>();
	port.sweepGate = gate.promise;
	const sweeping = manager!.recover();
	await eventually(() => port.sweepInFlight === 1, "the sweep did not start a read");
	const fresh = sweepOrigin(99);
	enqueueAt(fresh, "fresh-message", "answer me now");
	await manager!.notifyInbound(fresh.key);
	expect(port.sends.some((send) => send.text === "answer me now")).toBe(true);
	// The sweep still holds its first read: the reply was admitted without it.
	expect(port.sweepInFlight).toBe(1);
	// The dispatch host-persistence read is interactive work. If it took the sweep
	// read slot it would queue behind the pinned sweep, and admission would wait
	// for a sweep this origin does not need.
	const freshSession = port.sends.find((send) => send.text === "answer me now")!.sessionId;
	const freshScopes = port.scopes.filter((scope) => scope.includes(`:${freshSession}:`));
	expect(freshScopes.length).toBeGreaterThan(0);
	expect(freshScopes.every((scope) => scope.endsWith(":interactive"))).toBe(true);
	gate.resolve();
	await sweeping;
	// The sweep's own reads stay serialized behind the shared slot.
	expect(port.sweepPeak).toBe(1);
});

test("a busy origin is deferred: no read, no apply, its late closure is a no-op, and the next sweep visits it", async () => {
	const port = new CountingReadPort();
	const timers: Array<{ work: () => void; delayMs: number }> = [];
	const logs: string[] = [];
	const origins = await restartWithRunningTurns(port, 2, {
		setTimeout: (work, delayMs) => {
			timers.push({ work, delayMs });
			return timers.length;
		},
		log: (line) => logs.push(line),
	});
	const [busy, idle] = origins as [SweepOrigin, SweepOrigin];
	const busySession = port.sends[0]!.sessionId;
	// Occupy the busy origin's mailbox with a model switch blocked on the port.
	const gate = Promise.withResolvers<void>();
	let blocked = false;
	const setModel = port.setModel.bind(port);
	port.setModel = async (input) => {
		blocked = true;
		await gate.promise;
		return await setModel(input);
	};
	const occupied = manager!.runModelCommand(busy.key, (apply) => apply("openai/gpt-test", () => {}));
	await eventually(() => blocked, "the model switch did not reach the port");
	// The switch's own binding check is a user-path read; count only the sweep from here.
	port.resetCounts();
	const sweeping = manager!.recover();
	await eventually(
		() => timers.some((timer) => timer.delayMs === SWEEP_MAILBOX_WAIT_MS),
		"the busy mailbox did not arm the deferral timer",
	);
	for (const timer of timers.filter((candidate) => candidate.delayMs === SWEEP_MAILBOX_WAIT_MS)) timer.work();
	await sweeping;
	expect(logs.some((line) => line.startsWith(`sweep_origin_deferred origin=${busy.key} driver=recover`))).toBe(true);
	expect(readsFor(port, busySession)).toEqual([]);
	expect(port.reads.length).toBeGreaterThan(0);
	expect(manager!.state(idle.key)).toBe("turn-running");
	gate.resolve();
	await occupied;
	await eventually(
		() => logs.some((line) => line.startsWith(`sweep_closure_abandoned origin=${busy.key}`)),
		"the deferred closure did not run as a no-op",
	);
	expect(readsFor(port, busySession)).toEqual([]);
	await manager!.recover();
	expect(readsFor(port, busySession).length).toBeGreaterThan(0);
	expect(port.sends).toHaveLength(2);
}, 30_000);

test("broker-generation reconciliation reads one origin at a time and still fences every turn", async () => {
	const port = new CountingReadPort();
	const logs: string[] = [];
	const origins = await restartWithRunningTurns(port, 5, { log: (line) => logs.push(line) });
	await manager!.recover();
	port.resetCounts();
	port.delayMs = 5;
	await manager!.onBrokerGeneration(1);
	for (const origin of origins)
		expect(logs.some((line) => line.startsWith(`broker_generation_fenced originKey=${origin.key} `))).toBe(true);
	expect(port.reads.filter((read) => read.startsWith("status:")).length).toBeGreaterThanOrEqual(origins.length);
	expect(port.peak).toBe(1);
	expect(port.sends).toHaveLength(origins.length);
	// One line per pass names its sweep reads (the cutover's real-consumer check reads probes>0).
	const pass = logs.find((line) => line.startsWith("persona_recovery_sweep driver=broker_generation "));
	expect(pass).toMatch(/ origins=5 started=5 deferred=0 probes=([1-9]\d*) handed_on=\d+ duration_ms=\d+$/);
}, 30_000);

test("a message for an origin whose sweep unit is running is admitted within 2s while other sweeps contend", async () => {
	const port = new CountingReadPort();
	const origins = await restartWithRunningTurns(port, 3);
	port.delayMs = 300;
	port.sweepOnlyDelay = true;
	// Other sweep drivers (lane, monitor, work observers) keep the read slot busy.
	let contending = true;
	const limiter = manager!.sweepLimiter;
	const contenders = Array.from({ length: 3 }, async () => {
		while (contending) await limiter.run(async () => await limiter.read(async () => await Bun.sleep(300)));
	});
	const sweeping = manager!.recover();
	const target = origins[0]!;
	await eventually(
		() => port.reads.some((read) => read.endsWith(`:${port.sends[0]!.sessionId}`)),
		"the sweep did not reach the first origin",
	);
	enqueueAt(target, "message-during-unit", "answer while recovering");
	const startedAt = performance.now();
	await manager!.notifyInbound(target.key);
	const admittedMs = performance.now() - startedAt;
	contending = false;
	await sweeping;
	await Promise.all(contenders);
	// The running turn takes the message as a steer once its unit releases the mailbox.
	expect(port.steers.some((steer) => steer.text.includes("answer while recovering"))).toBe(true);
	expect(admittedMs).toBeLessThan(2_000);
	expect(port.peak).toBe(1);
}, 30_000);

test("every periodic persona sweep reads in sweep scope; user-path reads stay interactive", async () => {
	const port = new CountingReadPort();
	const origins = await restartWithRunningTurns(port, 2);
	await manager!.recover();
	await manager!.tick();
	await manager!.onBrokerGeneration(1);
	await manager!.sweepIdleHosts();
	const periodic = port.scopes.slice();
	expect(periodic.length).toBeGreaterThan(0);
	expect(periodic.every((entry) => entry.endsWith(":sweep"))).toBe(true);
	port.resetCounts();
	// A user message's binding check is ordinary work.
	const fresh = sweepOrigin(42);
	enqueueAt(fresh, "fresh-user", "hello");
	await manager!.notifyInbound(fresh.key);
	enqueueAt(origins[1]!, "steer-user", "more");
	await manager!.notifyInbound(origins[1]!.key);
	expect(port.scopes.every((entry) => entry.endsWith(":interactive"))).toBe(true);
	expect(inSweep()).toBe(false);
});

test("the generation fence leaves bound.brokerGeneration alone: a fenced old-generation turn gets no transcript failure probe", async () => {
	const port = new CountingReadPort();
	let generation = 0;
	const origins = await restartWithRunningTurns(port, 2, { brokerGeneration: () => generation });
	await manager!.recover();
	generation = 1;
	await manager!.onBrokerGeneration(1);
	const probesBefore = port.failureEvidenceProbes.length;
	for (const send of port.sends) port.fail(send.opRef, "scripted failure");
	for (const origin of origins) await manager!.reconcile(origin.key);
	// Settlement gates compare the bound's generation with the broker's: a fenced
	// turn still carries generation 0, so no failed-turn transcript probe runs for it.
	expect(port.failureEvidenceProbes.length).toBe(probesBefore);
});

test("an escalation burst after a restart still reads one at a time", async () => {
	const port = new CountingReadPort();
	const logs: string[] = [];
	const origins = await restartWithRunningTurns(port, 6, { log: (line) => logs.push(line), unresolvedHoldMs: 1 });
	// Every host is gone and every operation is unknown: each origin escalates its held turn.
	for (const send of port.sends) {
		port.forgetOperation(send.opRef);
		port.setSessionState(send.sessionId, { live: false });
	}
	await Bun.sleep(5);
	port.delayMs = 5;
	await manager!.recover();
	expect(port.reads.length).toBeGreaterThanOrEqual(origins.length * 4);
	expect(port.peak).toBe(1);
	expect(port.sends).toHaveLength(origins.length);
	// The burst really escalated every origin.
	expect(logs.filter((line) => line.startsWith("recovery_hold_escalated ")).length).toBe(origins.length);
}, 30_000);

test("idle-host retirement of several origins lends the turn through each termination and settles at one read at a time", async () => {
	const port = new CountingReadPort();
	const logs: string[] = [];
	home = await mkdtemp(join(tmpdir(), "gajaeway-persona-sweep-"));
	database = await Store.open(join(home, "gateway.db"));
	attachTestBrokerOwnership(database, port, join(home, "agent"));
	manager = newManager(port, { log: (line) => logs.push(line), hostIdleRetireMs: 1 });
	const origins = Array.from({ length: 4 }, (_, index) => sweepOrigin(index));
	for (const origin of origins) {
		enqueueAt(origin, `idle-${origin.key}`, "answer once");
		await manager.notifyInbound(origin.key);
	}
	for (const send of port.sends) port.complete(send.opRef, "done");
	for (const origin of origins) await manager.tick(origin.key);
	await eventually(
		() => port.sends.every((send) => database!.inbox.turnRow(send.opRef)?.turn_state === "done"),
		"turns did not settle",
	);
	await Bun.sleep(5);
	port.resetCounts();
	port.delayMs = 5;
	port.terminationGraceMs = 20;
	const outcome = await Promise.race([
		manager.sweepIdleHosts().then((retired) => `retired=${retired}`),
		Bun.sleep(5_000).then(() => "hung"),
	]);
	expect(outcome).toBe(`retired=${origins.length}`);
	expect(port.peak).toBe(1);
	expect(logs.filter((line) => line.startsWith("persona_host_retired ")).length).toBe(origins.length);
}, 30_000);

test("a busy origin's generation fence still applies while its reconcile is deferred", async () => {
	const port = new CountingReadPort();
	const timers: Array<{ work: () => void; delayMs: number }> = [];
	const logs: string[] = [];
	const origins = await restartWithRunningTurns(port, 2, {
		setTimeout: (work, delayMs) => {
			timers.push({ work, delayMs });
			return timers.length;
		},
		log: (line) => logs.push(line),
	});
	await manager!.recover();
	const busy = origins[0]!;
	const gate = Promise.withResolvers<void>();
	let blocked = false;
	const setModel = port.setModel.bind(port);
	port.setModel = async (input) => {
		blocked = true;
		await gate.promise;
		return await setModel(input);
	};
	const occupied = manager!.runModelCommand(busy.key, (apply) => apply("openai/gpt-test", () => {}));
	await eventually(() => blocked, "the model switch did not reach the port");
	const fencing = manager!.onBrokerGeneration(1);
	await eventually(
		() => timers.some((timer) => timer.delayMs === SWEEP_MAILBOX_WAIT_MS),
		"the busy mailbox did not arm the deferral timer",
	);
	for (const timer of timers.filter((candidate) => candidate.delayMs === SWEEP_MAILBOX_WAIT_MS)) timer.work();
	gate.resolve();
	await occupied;
	await fencing;
	expect(
		logs.some((line) => line.startsWith(`sweep_origin_deferred origin=${busy.key} driver=broker_generation`)),
	).toBe(true);
	// Deferred reconcile, applied fence: every origin's relay was fenced.
	for (const origin of origins)
		expect(logs.some((line) => line.startsWith(`broker_generation_fenced originKey=${origin.key} `))).toBe(true);
	expect(
		logs.some((line) =>
			line.startsWith("persona_recovery_sweep driver=broker_generation origins=2 started=1 deferred=1 "),
		),
	).toBe(true);
}, 30_000);

test("stopping the manager mid-sweep releases the sweep turn and settles the sweep", async () => {
	const port = new CountingReadPort();
	await restartWithRunningTurns(port, 4);
	port.delayMs = 20;
	const sweeping = manager!.recover();
	await eventually(() => port.reads.length > 0, "the sweep did not start");
	await manager!.stop();
	await expect(Promise.race([sweeping.then(() => "settled"), Bun.sleep(2_000).then(() => "hung")])).resolves.toBe(
		"settled",
	);
}, 30_000);
