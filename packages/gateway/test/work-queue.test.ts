import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type OriginRef, originKey } from "@gajae-gateway/protocol";
import { LaneGovernor, workSessionKey } from "../src/orchestrator/lane-governor";
import { WorkLaneManager } from "../src/orchestrator/work-lane";
import { Store } from "../src/store";
import { ScriptedSessionPort } from "./session-port.fake";

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});
const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "queue-one" };
const otherOrigin: OriginRef = { ...origin, conversationId: "queue-two" };

async function until(predicate: () => boolean): Promise<void> {
	for (let i = 0; i < 600 && !predicate(); i++) await Bun.sleep(5);
	expect(predicate()).toBe(true);
}

async function fixture(maxLanes = 20) {
	const directory = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-work-queue-")));
	const databasePath = join(directory, "gateway.db");
	const gajaewayHome = join(directory, "home");
	const serviceDirectory = join(directory, "service");
	await mkdir(gajaewayHome);
	await mkdir(serviceDirectory);
	let db = await Store.open(databasePath);
	let owner = origin;
	const port = new ScriptedSessionPort({
		onBind: (input) => {
			const sessionId = db.bindings.getSessionRecord(input.originKey)?.sessionId || crypto.randomUUID();
			db.transaction((tx) => db.bindings.bind(tx, input.originKey, sessionId));
			return sessionId;
		},
	});
	for (const target of [origin, otherOrigin]) {
		db.transaction((tx) => db.bindings.rotateEpoch(tx, originKey(target), JSON.stringify(target)));
	}
	const createManager = () =>
		new WorkLaneManager({
			database: db,
			port,
			lanes: new LaneGovernor({ database: db, sessionPort: port, laneRoot: gajaewayHome, maxLanes }),
			gajaewayHome,
			serviceDirectory,
			ownerTarget: () => owner,
			pollMs: 5,
			brokerWait: { deadlineMs: 0 },
			deliverFallback: () => {},
		});
	let manager = createManager();
	cleanups.push(async () => {
		await manager.stop();
		db.close();
		await rm(directory, { recursive: true, force: true });
	});
	const entries = (target = origin) => db.transaction((tx) => db.workQueue.list(tx, originKey(target)));
	return {
		get db() {
			return db;
		},
		get manager() {
			return manager;
		},
		port,
		directory,
		entries,
		seed(name: string, target = origin) {
			const id = crypto.randomUUID();
			db.transaction((tx) =>
				db.workQueue.add(tx, {
					id,
					name,
					text: `task ${name}`,
					originKey: originKey(target),
					cwd: directory,
					state: "queued",
					createdAt: new Date().toISOString(),
				}),
			);
			return id;
		},
		limit(limit: number, target = origin) {
			db.transaction((tx) => db.workQueue.setLimit(tx, originKey(target), limit));
		},
		async start(name: string, target = origin) {
			owner = target;
			const result = await manager.start({ name, text: `task ${name}`, cwd: directory });
			if (!result.started) throw new Error("unexpected held lane");
			return result;
		},
		async restart(recover = true) {
			await manager.stop();
			db.close();
			db = await Store.open(databasePath);
			manager = createManager();
			if (recover) await manager.recover();
		},
	};
}

test("queue persistence preserves queued entry and per-conversation limit across store restart", async () => {
	const f = await fixture();
	f.limit(1);
	f.seed("durable");
	const before = f.entries();
	await f.restart(false);
	expect(f.entries()).toEqual(before);
	expect(f.entries()[0]?.state).toBe("queued");
	expect(f.db.transaction((tx) => f.db.workQueue.getLimit(tx, originKey(origin)))).toBe(1);
});

test("queue auto-advance starts the oldest queued entry after lane settlement", async () => {
	const f = await fixture();
	f.limit(1);
	const first = await f.start("first");
	f.seed("second");
	f.seed("third");
	expect(f.port.sends).toHaveLength(1);
	f.port.complete(first.opRef, "done");
	await until(() => f.entries()[0]?.state === "started");
	await Bun.sleep(50);
	expect(f.port.sends).toHaveLength(2);
	expect(f.port.sends[1]?.text).toBe("task second");
	expect(f.entries()[1]?.state).toBe("queued");
});

test("queue advancement respects global lane cap even when conversation has free slots", async () => {
	const f = await fixture(3);
	f.limit(3);
	const first = await f.start("first");
	await f.start("still-running");
	f.seed("next");
	f.seed("over-cap");
	f.port.complete(first.opRef, "done");
	await until(() => f.entries()[0]?.state === "started");
	// Settled hosts remain bound, so only the third global host slot is available.
	await until(() => Boolean(f.entries()[1]?.last_error));
	expect(f.port.sends).toHaveLength(3);
	expect(f.db.bindings.workLaneRows()).toHaveLength(3);
	expect(f.entries()[1]?.state).toBe("queued");
});

test("queue limit one admits exactly one of three entries per completion", async () => {
	const f = await fixture();
	f.limit(1);
	const first = await f.start("first");
	for (const name of ["second", "third", "fourth"]) f.seed(name);
	let opRef = first.opRef;
	for (let count = 1; count <= 3; count++) {
		f.port.complete(opRef, "done");
		await until(() => f.entries().filter((entry) => entry.state === "started").length === count);
		await Bun.sleep(50);
		expect(f.port.sends).toHaveLength(count + 1);
		expect(f.entries().filter((entry) => entry.state === "queued")).toHaveLength(3 - count);
		expect(f.db.work.workAttemptOpen()).toHaveLength(1);
		opRef = f.port.sends[count]!.opRef;
	}
});

test("queue admission failure leaves entry queued with an error and retries on recovery", async () => {
	const f = await fixture();
	f.limit(1);
	const first = await f.start("first");
	f.seed("retry");
	const bind = f.port.bind.bind(f.port);
	f.port.bind = async (input) => {
		if (input.originKey === workSessionKey("retry")) throw new Error("injected queue bind failure");
		return bind(input);
	};
	f.port.complete(first.opRef, "done");
	await until(() => Boolean(f.entries()[0]?.last_error));
	expect(f.entries()[0]?.state).toBe("queued");
	expect(f.port.sends).toHaveLength(1);
	f.port.bind = bind;
	await f.restart();
	await until(() => f.entries()[0]?.state === "started");
	expect(f.entries()[0]?.last_error).toBeNull();
	expect(f.port.sends).toHaveLength(2);
});

test("startup recovery starts persisted queued entries up to the conversation limit", async () => {
	const f = await fixture();
	f.limit(2);
	for (const name of ["first", "second", "third"]) f.seed(name);
	await f.restart();
	await until(() => f.entries().filter((entry) => entry.state === "started").length === 2);
	await Bun.sleep(50);
	expect(f.port.sends.map((send) => send.text)).toEqual(["task first", "task second"]);
	expect(f.entries()[2]?.state).toBe("queued");
});

test("queue advancement skips removed entries and starts the next eligible entry", async () => {
	const f = await fixture();
	f.limit(1);
	const first = await f.start("first");
	f.seed("removed");
	f.seed("eligible");
	f.db.transaction((tx) => f.db.workQueue.removeByName(tx, originKey(origin), "removed"));
	f.port.complete(first.opRef, "done");
	await until(() => f.entries()[1]?.state === "started");
	expect(f.entries()[0]?.state).toBe("removed");
	expect(f.port.sends.map((send) => send.text)).toEqual(["task first", "task eligible"]);
});

test("queue names are unique within a conversation but independent across conversations", async () => {
	const f = await fixture();
	f.limit(1);
	await f.start("active");
	f.seed("same-name");
	expect(() => f.seed("same-name")).toThrow();
	expect(await f.manager.queueAdd({ name: "same-name", text: "duplicate", cwd: f.directory })).toMatchObject({
		queued: false,
	});
	expect(() => f.seed("same-name", otherOrigin)).not.toThrow();
	expect(f.entries()).toHaveLength(1);
	expect(f.entries(otherOrigin)).toHaveLength(1);
});

test("settlement advances only the completing conversation's queue", async () => {
	const f = await fixture();
	f.limit(1);
	f.limit(1, otherOrigin);
	const first = await f.start("first", origin);
	f.seed("origin-one-next", origin);
	// Origin two deliberately has free slots: a global drain on origin one's settlement is wrong.
	f.seed("origin-two-next", otherOrigin);
	f.port.complete(first.opRef, "done");
	await until(() => f.entries()[0]?.state === "started");
	// Allow the entire asynchronous drain to finish before asserting no cross-origin admission.
	await Bun.sleep(100);
	expect(f.entries(otherOrigin)[0]?.state).toBe("queued");
	expect(f.port.sends.map((send) => send.text)).toEqual(["task first", "task origin-one-next"]);
});
