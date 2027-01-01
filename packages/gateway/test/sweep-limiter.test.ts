import { afterEach, expect, test } from "bun:test";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { CliResult, CliRunner } from "@gajae-gateway/subsession";
import { MAX_SNAPSHOT_BYTES } from "../src/orchestrator/observer-snapshot";
import { BrokerSessionPort } from "../src/orchestrator/session-port";
import {
	inSweep,
	SWEEP_READ_TIMEOUT_MS,
	SweepLimiter,
	SweepSlotTimeoutError,
	SweepTurns,
	sweepControl,
	sweepHandOn,
} from "../src/orchestrator/sweep-limiter";
import { TailRunner } from "../src/orchestrator/tail-runner";
import { Store } from "../src/store";
import { createOwnedSessionFixture, initializeTestBrokerAuthority, noRelay } from "./session-port.fake";

let home = "";
let database: Store | undefined;

afterEach(async () => {
	database?.close();
	database = undefined;
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
});

function deferred<T = void>() {
	let resolve!: (value: T) => void;
	const promise = new Promise<T>((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

test("sweep reads share one slot process-wide; nested scopes join, control leaves the scope", async () => {
	const limiter = new SweepLimiter();
	let inFlight = 0;
	let peak = 0;
	const read = () =>
		limiter.read(async () => {
			inFlight++;
			peak = Math.max(peak, inFlight);
			await Bun.sleep(5);
			inFlight--;
		});
	await Promise.all(Array.from({ length: 12 }, () => limiter.run(read)));
	expect(peak).toBe(1);

	const seen: boolean[] = [];
	await limiter.run(async () => {
		seen.push(inSweep());
		await limiter.run(async () => seen.push(inSweep()));
		await sweepControl(async () => seen.push(inSweep()));
		seen.push(inSweep());
	});
	expect(seen).toEqual([true, true, false, true]);
	expect(inSweep()).toBe(false);
});

test("a control operation hands the turn to the next unit; the unit continues without it", async () => {
	const limiter = new SweepLimiter();
	const turns = new SweepTurns();
	const order: string[] = [];
	const control = deferred();
	const first = await turns.take();
	const unitA = limiter.runTurn(first, async () => {
		order.push("A:read");
		await sweepControl(async () => {
			order.push("A:control-start");
			await control.promise;
			order.push("A:control-end");
		});
		order.push("A:after-control");
	});
	// B takes the turn while A is inside its control operation.
	const second = await turns.take();
	order.push("B:took-turn");
	control.resolve();
	// A finishes without waiting for the turn back, while B still holds it.
	await unitA;
	expect(order).toEqual(["A:read", "A:control-start", "B:took-turn", "A:control-end", "A:after-control"]);
	expect(first.held).toBe(false);
	expect(second.held).toBe(true);
	// Releasing a handed-on turn is a no-op; only the holder frees the slot.
	first.release();
	expect(turns.tryTake()).toBeUndefined();
	second.release();
	const next = turns.tryTake();
	expect(next).toBeDefined();
	expect(turns.tryTake()).toBeUndefined();
	next?.release();
});

async function ownedPort(cli: CliRunner, generation: () => number = () => 0) {
	home = await mkdtemp(join(tmpdir(), "gajaeway-sweep-limiter-"));
	database = await Store.open(join(home, "gateway.db"));
	const authority = initializeTestBrokerAuthority(database, join(home, "agent"));
	const repo = join(home, "workspace");
	const sessionIds = Array.from({ length: 6 }, (_, index) => `00000000-0000-0000-0000-00000000000${index}`);
	for (const [index, sessionId] of sessionIds.entries())
		await createOwnedSessionFixture(database, authority, { sessionId, repo, originKey: `origin-${index}`, epoch: 0 });
	const port = new BrokerSessionPort({
		authority,
		database,
		cli,
		tailRunner: new TailRunner({ stream: noRelay, repo }),
		sleep: async () => {},
		brokerGeneration: generation,
	});
	return { port, repo, sessionIds };
}

function liveInspect(): CliResult {
	return {
		exitCode: 0,
		stdout: JSON.stringify({ ok: true, result: { session: { live: true } } }),
		stderr: "",
	};
}

test("CLI reads inside a sweep run one at a time at background priority under the sweep bound", async () => {
	type Call = { readonly priority?: string; readonly timeoutMs?: number };
	const calls: Call[] = [];
	let inFlight = 0;
	let peak = 0;
	const cli: CliRunner = async (args, options) => {
		if (!args.includes("inspect")) throw new Error(`unexpected command ${args.join(" ")}`);
		calls.push({ ...(options?.priority ? { priority: options.priority } : {}), timeoutMs: options?.timeoutMs });
		inFlight++;
		peak = Math.max(peak, inFlight);
		await Bun.sleep(5);
		inFlight--;
		return liveInspect();
	};
	const { port, repo, sessionIds } = await ownedPort(cli);
	const limiter = new SweepLimiter();

	await Promise.all(sessionIds.map((sessionId) => limiter.run(async () => await port.liveness({ sessionId, repo }))));
	expect(peak).toBe(1);
	expect(calls).toHaveLength(sessionIds.length);
	for (const call of calls) expect(call).toEqual({ priority: "background", timeoutMs: SWEEP_READ_TIMEOUT_MS });

	// The same reads outside a sweep are ordinary interactive work and stay concurrent.
	calls.length = 0;
	peak = 0;
	await Promise.all(sessionIds.map(async (sessionId) => await port.liveness({ sessionId, repo })));
	expect(peak).toBe(sessionIds.length);
	for (const call of calls) expect(call.priority).toBeUndefined();
});

test("a sweep read that straddles a broker replacement is unknown, never evidence", async () => {
	let generation = 1;
	let liveCalls = 0;
	const cli: CliRunner = async (args) => {
		if (args.includes("inspect")) {
			liveCalls++;
			generation++;
			return {
				exitCode: 0,
				stdout: JSON.stringify({ ok: true, result: { session: { sessionId: args[3], live: false } } }),
				stderr: "",
			};
		}
		throw new Error(`unexpected command ${args.join(" ")}`);
	};
	const { port, repo, sessionIds } = await ownedPort(cli, () => generation);
	const sessionId = sessionIds[0]!;
	const limiter = new SweepLimiter();
	// `live: false` read across the generation change must not reach the caller as "not live".
	expect(await limiter.run(async () => await port.liveness({ sessionId, repo }))).toEqual({
		live: undefined,
		disowned: false,
	});
	// A strict read surfaces the broker-unavailable class its callers already treat as unknown.
	await expect(limiter.run(async () => await port.inspect({ sessionId, repo }))).rejects.toThrow("broker_unavailable");
	// Outside a sweep the read is returned as the broker gave it.
	expect((await port.liveness({ sessionId, repo })).live).toBe(false);
	expect(liveCalls).toBe(3);
});

test("observer snapshots use a bounded background read and endpoint_stale remains exact evidence", async () => {
	const commands: string[][] = [];
	let generation = 1;
	let changeGeneration = false;
	let fail = false;
	const cli: CliRunner = async (args, options) => {
		commands.push([...args]);
		if (args.includes("list")) {
			expect(options?.priority).toBe("background");
			expect(options?.timeoutMs).toBe(2_000);
			expect(options?.queueTimeoutMs).toBe(2_000);
			expect(options?.maxStdoutBytes).toBe(MAX_SNAPSHOT_BYTES);
			if (fail) throw new Error("timeout");
			if (changeGeneration) generation++;
			return {
				exitCode: 0,
				stderr: "",
				stdout: JSON.stringify({
					ok: true,
					result: { version: 2, source: "broker", scope: "all", indexSeq: 1, sessions: [], warnings: [] },
				}),
			};
		}
		return { exitCode: 1, stderr: "", stdout: JSON.stringify({ ok: false, error: { code: "endpoint_stale" } }) };
	};
	const { port, repo, sessionIds } = await ownedPort(cli, () => generation);
	const limiter = new SweepLimiter();
	const snapshot = await limiter.run(() => port.observerSnapshot());
	expect(snapshot?.has(sessionIds[0]!)).toBe(false);
	expect(commands[0]).toEqual(["sdk", "session", "list", "--scope", "all", "--attach-only", "--json"]);
	expect(await limiter.run(() => port.liveness({ sessionId: sessionIds[0]!, repo }))).toEqual({
		live: undefined,
		disowned: true,
	});
	changeGeneration = true;
	expect(await limiter.run(() => port.observerSnapshot())).toBeUndefined();
	fail = true;
	expect(await limiter.run(() => port.observerSnapshot())).toBeUndefined();
});

test("an optional sweep read cancels its queued work when slot acquisition exceeds its deadline", async () => {
	const limiter = new SweepLimiter();
	const gate = deferred();
	const holding = limiter.read(async () => await gate.promise);
	let ran = false;
	const optional = limiter.run(
		() =>
			limiter.read(async () => {
				ran = true;
				return "value";
			}),
		{ slotAcquireTimeoutMs: 20 },
	);
	await expect(optional).rejects.toBeInstanceOf(SweepSlotTimeoutError);
	expect(ran).toBe(false);
	gate.resolve();
	await holding;
	// The expired waiter was removed: a later read takes the slot immediately.
	expect(await limiter.run(() => limiter.read(async () => "next"))).toBe("next");
	expect(ran).toBe(false);
});

test("a control operation inside a sweep never waits for the sweep read slot", async () => {
	const readStarted = deferred();
	const readGate = deferred();
	const authority = { endpointGeneration: 7, endpointIncarnation: "a".repeat(64) };
	const closed: Array<string | undefined> = [];
	const cli: CliRunner = async (args, options) => {
		if (args.includes("inspect")) {
			readStarted.resolve();
			await readGate.promise;
			return liveInspect();
		}
		if (args.includes("session.list")) {
			expect(options?.priority).toBeUndefined();
			const { resolveSessionId } = JSON.parse(args[args.indexOf("--json-input") + 1] ?? "");
			const result = { sessions: [{ sessionId: resolveSessionId, ...authority }] };
			return { exitCode: 0, stdout: JSON.stringify({ ok: true, result }), stderr: "" };
		}
		if (args.includes("session.close")) {
			const request = JSON.parse(args[args.indexOf("--json-input") + 1] ?? "");
			expect(request).toEqual({ sessionId: sessionIds[1], ...authority });
			closed.push(options?.priority);
			return { exitCode: 0, stdout: JSON.stringify({ ok: true, result: {} }), stderr: "" };
		}
		throw new Error(`unexpected command ${args.join(" ")}`);
	};
	const { port, repo, sessionIds } = await ownedPort(cli);
	const limiter = new SweepLimiter();
	// One sweep read holds the slot...
	const reading = limiter.run(async () => await port.liveness({ sessionId: sessionIds[0]!, repo }));
	await readStarted.promise;
	// ...while another sweep's close (a control operation) proceeds as interactive work.
	await limiter.run(async () => await port.close({ sessionId: sessionIds[1]!, repo }));
	expect(closed).toEqual([undefined]);
	readGate.resolve();
	expect((await reading).live).toBe(true);
});

test("a monitor queued during a persona read can proceed before the unit requests another read", async () => {
	const limiter = new SweepLimiter();
	const turn = await new SweepTurns().take();
	const started = deferred();
	const finish = deferred();
	const order: string[] = [];
	const page = limiter.runTurn(turn, () =>
		limiter.read(async () => {
			started.resolve();
			await finish.promise;
			order.push("page");
		}),
	);
	await started.promise;
	const monitor = limiter.run(() => limiter.read(async () => void order.push("monitor")));
	finish.resolve();
	await page;
	expect(turn.held).toBe(true);
	order.push("between-reads");
	turn.release();
	await monitor;
	expect(order).toEqual(["page", "monitor", "between-reads"]);
});

test("a persona unit yields once then competes with bounded priority under sustained contention", async () => {
	const limiter = new SweepLimiter();
	const turns = new SweepTurns();
	const order: string[] = [];
	const read = (label: string) =>
		limiter.read(async () => {
			order.push(label);
			await Bun.sleep(2);
		});
	const turn = await turns.take();
	await limiter.runTurn(turn, () => read("unit-1"));
	const other = limiter.run(async () => Promise.all([read("lane"), read("monitor")]));
	await limiter.runTurn(turn, async () => {
		for (let i = 2; i <= 12; i++) await read(`unit-${i}`);
	});
	turn.release();
	await other;
	expect(order.slice(0, 4)).toEqual(["unit-1", "lane", "unit-2", "unit-3"]);
	expect(order.indexOf("monitor")).toBeLessThan(order.indexOf("unit-12"));
});

test("transcript continuation hands off the persona turn without losing the earlier spoken answer", async () => {
	const limiter = new SweepLimiter();
	const turns = new SweepTurns();
	const turn = await turns.take();
	const held: boolean[] = [];
	const continuation = deferred();
	const finishPage = deferred();
	const order: string[] = [];
	const { port, repo, sessionIds } = await ownedPort(async (args, options) => {
		expect(options?.priority).toBe("background");
		held.push(turn.held);
		const last = args.includes("last-page");
		if (args.includes("next-page")) {
			continuation.resolve();
			await finishPage.promise;
			order.push("page-2");
		}
		if (last) order.push("page-3");
		const page = {
			items: [{ role: "assistant", ts: new Date().toISOString(), body: held.length === 1 ? "answer" : "[SILENT]" }],
			complete: last,
			continuationCursor: held.length === 1 ? "next-page" : "last-page",
		};
		return { exitCode: 0, stdout: JSON.stringify({ page }), stderr: "" };
	});
	const recovery = limiter.runTurn(turn, () =>
		port.fetchAssistantSince({ sessionId: sessionIds[0]!, repo, notBeforeMs: 0, preferSpoken: true }),
	);
	await continuation.promise;
	// Another origin can start during pagination, but its read and a waiting
	// monitor must both serialize with the active page and progress before page 3.
	const next = await turns.take();
	const monitor = limiter.run(() => limiter.read(async () => void order.push("monitor")));
	const origin = limiter
		.runTurn(next, () => limiter.read(async () => void order.push("origin")))
		.finally(() => next.release());
	finishPage.resolve();
	const [result] = await Promise.all([recovery, monitor, origin]);
	expect(held).toEqual([true, false, false]);
	expect(order).toEqual(["page-2", "origin", "monitor", "page-3"]);
	expect(result).toMatchObject({ text: "answer", pages: 3 });
	turn.release();
});

test("a unit gives the read slot up with its turn and a finished unit leaks no slot", async () => {
	const limiter = new SweepLimiter();
	const turns = new SweepTurns();
	const order: string[] = [];
	const control = Promise.withResolvers<void>();
	const turn = await turns.take();
	let late: Promise<void> | undefined;
	const unit = limiter.runTurn(turn, async () => {
		await limiter.read(async () => void order.push("unit-1"));
		await sweepControl(async () => {
			order.push("control");
			await control.promise;
		});
		await limiter.read(async () => void order.push("unit-2"));
		// A fire-and-forget read that outlives the unit.
		late = Bun.sleep(5).then(async () => await limiter.read(async () => void order.push("late")));
	});
	await Bun.sleep(1);
	// While the unit is inside its control operation another sweep can read.
	await limiter.run(async () => await limiter.read(async () => void order.push("lane-during-control")));
	control.resolve();
	await unit;
	turn.release();
	await late;
	await limiter.run(async () => await limiter.read(async () => void order.push("after")));
	expect(order).toEqual(["unit-1", "control", "lane-during-control", "unit-2", "late", "after"]);
});

test("sweepHandOn keeps the sweep scope while handing the turn on", async () => {
	const limiter = new SweepLimiter();
	const turns = new SweepTurns();
	const turn = await turns.take();
	const seen: boolean[] = [];
	const step = Promise.withResolvers<void>();
	const unit = limiter.runTurn(turn, async () => {
		await sweepHandOn(async () => {
			seen.push(inSweep());
			await step.promise;
		});
	});
	await Bun.sleep(1);
	const next = turns.tryTake();
	expect(next).toBeDefined();
	step.resolve();
	await unit;
	next?.release();
	turn.release();
	expect(seen).toEqual([true]);
});

test("BrokerSessionPort control methods leave the sweep scope; host termination hands the turn on but keeps its reads in scope", async () => {
	const file = await readFile(join(import.meta.dir, "../src/orchestrator/session-port.ts"), "utf8");
	const source = file.slice(file.indexOf("export class BrokerSessionPort"));
	const control = [
		"bind",
		"resume",
		"send",
		"steer",
		"setModel",
		"setServiceTier",
		"close",
		"attachTail",
		"runCompaction",
		"runExclusive",
		"request",
	];
	for (const method of control) {
		const at = source.search(new RegExp(`\\n\\t(async )?${method}(<T>)?\\(`));
		expect(at, `${method} not found`).toBeGreaterThan(0);
		const body = source.slice(at, source.indexOf("\n\t}\n", at));
		expect(body, `${method} must leave sweep scope first`).toMatch(
			/\{\n(\t\t\/\/[^\n]*\n)*\t\tif \(inSweep\(\)\) return (await )?sweepControl\(/,
		);
	}
	const terminate = source.slice(source.search(/\n\tasync terminateHost\(/));
	expect(terminate.slice(0, 600)).toContain("return await sweepHandOn(");
});

test("a sweep read keeps a caller's own longer budget", async () => {
	const timeouts: Array<{ readonly op: string; readonly timeoutMs?: number }> = [];
	const cli: CliRunner = async (args, options) => {
		timeouts.push({ op: args.includes("turn.result") ? "turn.result" : "inspect", timeoutMs: options?.timeoutMs });
		if (args.includes("inspect")) return liveInspect();
		return { exitCode: 0, stdout: JSON.stringify({ ok: false, error: { code: "not_found" } }), stderr: "" };
	};
	const { port, repo, sessionIds } = await ownedPort(cli);
	const limiter = new SweepLimiter();
	const sessionId = sessionIds[0]!;
	// turn.result brings a 15s budget: a sweep must not cut it to 10s and turn
	// a slow-but-answering read into a spent output attempt.
	await limiter.run(
		async () =>
			await port.fetchWorkerOutput({ sessionId, repo, opRef: "gw-w-sweep-budget", notBeforeMs: Date.now() - 1_000 }),
	);
	await limiter.run(async () => await port.liveness({ sessionId, repo }));
	expect(timeouts).toEqual([
		{ op: "turn.result", timeoutMs: 15_000 },
		{ op: "inspect", timeoutMs: SWEEP_READ_TIMEOUT_MS },
	]);
});

test("a unit that handed its turn on never deadlocks with the unit that took it", async () => {
	const limiter = new SweepLimiter();
	const turns = new SweepTurns();
	const order: string[] = [];
	let inFlight = 0;
	let peak = 0;
	const b1Started = deferred();
	const releaseB1 = deferred();
	const read = (label: string, gate?: Promise<void>) =>
		limiter.read(async () => {
			inFlight++;
			peak = Math.max(peak, inFlight);
			order.push(label);
			if (label === "b-1") b1Started.resolve();
			if (gate) await gate;
			inFlight--;
		});
	const first = await turns.take();
	const unitA = limiter.runTurn(first, async () => {
		await read("a-1");
		// Host termination: the turn goes on, and the termination still reads and
		// then waits through its grace while the next unit runs.
		await sweepHandOn(async () => {
			await read("a-handed-on");
			// Hold the hand-on step until B's first read has the slot, so A's next
			// read is requested while B is still inside that read.
			await b1Started.promise;
		});
		const a2 = read("a-2");
		// Let A's serialized read queue on the slot while B holds it.
		await Promise.resolve();
		releaseB1.resolve();
		await a2;
	});
	const second = await turns.take();
	const unitB = limiter
		.runTurn(second, async () => {
			await read("b-1", releaseB1.promise);
			await read("b-2");
			await read("b-3");
		})
		.finally(() => second.release());
	const outcome = await Promise.race([
		Promise.all([unitA, unitB]).then(() => "settled"),
		Bun.sleep(2_000).then(() => "deadlock"),
	]);
	first.release();
	expect(outcome).toBe("settled");
	expect(peak).toBe(1);
	expect(order.slice(0, 3)).toEqual(["a-1", "a-handed-on", "b-1"]);
	// A's later read is let in at one of B's read boundaries, not after B's whole unit.
	expect(order.indexOf("a-2")).toBeLessThan(order.indexOf("b-3"));
}, 30_000);
