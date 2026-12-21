import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type OriginRef, originKey } from "@gajae-gateway/protocol";
import { LaneGovernor, laneJobIdentity, workSessionKey } from "../src/orchestrator/lane-governor";
import { WorkLaneManager } from "../src/orchestrator/work-lane";
import { Store } from "../src/store";
import { ScriptedSessionPort, steerRefused } from "./session-port.fake";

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
			db.transaction((tx) => {
				const authority = db.bindings.authority;
				if (!authority) return db.bindings.bind(tx, input.originKey, sessionId);
				db.bindings.recordOwnedBinding(tx, {
					authority,
					sessionId,
					originKey: input.originKey,
					epoch: db.bindings.getSessionRecord(input.originKey)?.epoch ?? 0,
					repo: directory,
				});
			});
			return sessionId;
		},
	});
	for (const target of [origin, otherOrigin]) {
		db.transaction((tx) => db.bindings.rotateEpoch(tx, originKey(target), JSON.stringify(target)));
	}
	let lanes: LaneGovernor;
	const createManager = () => {
		lanes = new LaneGovernor({ database: db, sessionPort: port, laneRoot: gajaewayHome, maxLanes });
		return new WorkLaneManager({
			database: db,
			port,
			lanes,
			gajaewayHome,
			serviceDirectory,
			ownerTarget: () => owner,
			pollMs: 5,
			helperRecheckMs: 20,
			brokerWait: { deadlineMs: 0 },
			deliverFallback: () => {},
		});
	};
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
		get lanes() {
			return lanes;
		},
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

test("rejected prepared queue work remains queued across drains and restart", async () => {
	const f = await fixture();
	const send = f.port.send.bind(f.port);
	f.port.send = async () => {
		throw steerRefused();
	};
	expect((await f.manager.queueAdd({ name: "rejected", text: "task", cwd: f.directory })).queued).toBe(true);
	await until(() => f.db.work.workAttemptOpen().length === 0);
	await f.manager.queueSetLimit(originKey(origin), 1);
	expect(f.entries()[0]?.state).toBe("queued");
	expect(f.entries()[0]?.last_error).toContain("send_rejected");
	expect(f.db.inbox.messageExists(`work-queue:${f.entries()[0]?.id}`)).toBe(false);
	await f.restart();
	await f.manager.queueSetLimit(originKey(origin), 1);
	expect(f.entries()[0]?.state).toBe("queued");
	const oldId = f.entries()[0]?.id;
	expect((await f.manager.queueRemove(originKey(origin), "rejected")).removed).toBe(true);
	const rejected = f.db.work.workAttemptGet(`gw-work-queue-${oldId}`);
	if (!rejected) throw new Error("missing rejected attempt");
	await f.port.close({ sessionId: rejected.sessionId, repo: f.directory });
	expect((await f.lanes.retire("rejected", "operator")).retired).toBe(true);
	f.port.send = send;
	expect((await f.manager.queueAdd({ name: "retry-rejected", text: "task", cwd: f.directory })).queued).toBe(true);
	expect(f.entries()[1]).toMatchObject({ state: "started", last_error: null });
	expect(f.port.sends).toHaveLength(1);
	expect(f.port.sends[0]?.opRef).not.toBe(`gw-work-queue-${oldId}`);
});

test("retirement releases global capacity to another conversation's blocked queue", async () => {
	const f = await fixture(1);
	const first = await f.start("occupant");
	f.seed("waiting", otherOrigin);
	await f.manager.queueSetLimit(originKey(otherOrigin), 1);
	expect(f.entries(otherOrigin)[0]?.last_error).toBeTruthy();
	f.port.complete(first.opRef, "done");
	await until(() => f.db.work.workAttemptOpen().length === 0);
	expect((await f.lanes.retire("occupant", "operator")).retired).toBe(true);
	await until(() => f.entries(otherOrigin)[0]?.state === "started");
});

for (const retirement of ["forced", "sweep", "dead"] as const) {
	test(`${retirement} retirement advances a different conversation's blocked queue`, async () => {
		const f = await fixture(1);
		await f.manager.recover();
		const first = await f.start("occupant");
		f.seed("waiting", otherOrigin);
		await f.manager.queueSetLimit(originKey(otherOrigin), 1);
		expect(f.entries(otherOrigin)[0]?.state).toBe("queued");
		f.port.complete(first.opRef, "done");
		await until(() => f.db.work.workAttemptOpen().length === 0);
		if (retirement === "sweep") expect(await f.lanes.sweep(Date.now() + f.lanes.idleRetireMs + 1)).toBe(1);
		else {
			await f.port.close({ sessionId: first.sessionId, repo: f.directory });
			if (retirement === "forced") expect((await f.lanes.forceRetire("occupant")).retired).toBe(true);
			else expect((await f.lanes.retireAllDead()).count).toBe(1);
		}
		await until(() => f.entries(otherOrigin)[0]?.state === "started");
	});
}

test("ambiguous prepared queue work is not replayed and advances only after acceptance reconciliation", async () => {
	const f = await fixture();
	const send = f.port.send.bind(f.port);
	const status = f.port.status.bind(f.port);
	let visible = false;
	f.port.status = async (input) =>
		visible ? status(input) : { operationRef: input.opRef, status: { status: "unknown" }, summaryCompleted: false };
	f.port.send = async (input) => {
		await send(input);
		throw new Error("receipt unavailable");
	};
	await f.manager.queueAdd({ name: "ambiguous", text: "task", cwd: f.directory });
	await f.manager.queueSetLimit(originKey(origin), 1);
	expect(f.entries()[0]?.state).toBe("queued");
	expect(f.port.sends).toHaveLength(1);
	await f.restart();
	await f.manager.queueSetLimit(originKey(origin), 1);
	expect(f.entries()[0]?.state).toBe("queued");
	visible = true;
	expect(f.db.inbox.messageExists(`work-queue:${f.entries()[0]?.id}`)).toBe(false);
	await until(() => f.entries()[0]?.state === "started");
	expect(f.port.sends).toHaveLength(1);
	expect(f.db.inbox.messageExists(`work-queue:${f.entries()[0]?.id}`)).toBe(true);
});

test("persisted queue notification destinations are validated again before dispatch", async () => {
	const f = await fixture();
	f.db.transaction((tx) =>
		f.db.workQueue.add(tx, {
			id: "legacy-notice",
			name: "legacy-notice",
			text: "task",
			originKey: originKey(origin),
			cwd: f.directory,
			notify: "work/task/worker",
			state: "queued",
			createdAt: new Date().toISOString(),
		}),
	);
	await f.restart();
	await f.manager.queueSetLimit(originKey(origin), 1);
	expect(f.entries()[0]?.state).toBe("queued");
	expect(f.entries()[0]?.last_error).toContain("chat or loopback");
	expect(f.port.sends).toHaveLength(0);
	expect(f.db.inbox.messageExists("work-queue:legacy-notice")).toBe(false);
});

test("queue notification targets reject separately owned sessions before persistence", async () => {
	const f = await fixture();
	for (const notifyOriginKey of ["monitor/eventtype/check", "work/task/worker"]) {
		expect(await f.manager.queueAdd({ name: "notice", text: "task", cwd: f.directory, notifyOriginKey })).toMatchObject(
			{ queued: false },
		);
	}
	expect(f.entries()).toHaveLength(0);
	expect(f.port.sends).toHaveLength(0);
});

test("historical queue entries do not reserve removed or started names", async () => {
	const f = await fixture();
	const removed = f.seed("reuse");
	await f.manager.queueRemove(originKey(origin), "reuse");
	const started = f.seed("reuse");
	f.db.transaction((tx) => f.db.workQueue.updateState(tx, started, "started", "old-op"));
	f.seed("reuse");
	expect(f.entries().map((entry) => entry.state)).toEqual(["removed", "started", "queued"]);
	expect(f.entries()[0]?.id).toBe(removed);
});

test("a removed snapshot cannot dispatch through a same-name replacement", async () => {
	const f = await fixture();
	f.seed("first");
	const removed = f.seed("second");
	const bind = f.port.bind.bind(f.port);
	f.port.bind = async (input) => {
		if (input.originKey === workSessionKey("first")) {
			f.db.transaction((tx) => f.db.workQueue.removeByName(tx, originKey(origin), "second"));
			f.seed("second");
		}
		return bind(input);
	};
	await f.manager.queueSetLimit(originKey(origin), 2);
	expect(f.port.sends).toHaveLength(1);
	expect(f.db.work.workAttemptGet(`gw-work-queue-${removed}`)).toBeUndefined();
	await f.manager.queueSetLimit(originKey(origin), 2);
	expect(f.port.sends[1]?.opRef).toBe(`gw-work-queue-${f.entries()[2]?.id}`);
});

for (const failBind of [false, true]) {
	test(`direct start reservation at limit one ${failBind ? "releases and wakes queued work on bind failure" : "holds queued work until settlement"}`, async () => {
		const f = await fixture();
		f.limit(1);
		const bind = f.port.bind.bind(f.port);
		let releaseBind!: () => void;
		const blocked = new Promise<void>((resolve) => {
			releaseBind = resolve;
		});
		let bindEntered = false;
		f.port.bind = async (input) => {
			if (input.originKey === workSessionKey("direct")) {
				bindEntered = true;
				await blocked;
				if (failBind) throw new Error("injected direct bind failure");
			}
			return bind(input);
		};
		// Attach the rejection handler before allowing the held bind to fail.
		const direct = f.start("direct").then(
			(result) => ({ result, error: undefined }),
			(error: unknown) => ({ result: undefined, error }),
		);
		try {
			await until(() => bindEntered);
			expect(await f.manager.queueAdd({ name: "waiting", text: "task waiting", cwd: f.directory })).toMatchObject({
				queued: true,
			});
			// Await a complete drain while the direct start has no persisted attempt yet.
			await f.manager.queueSetLimit(originKey(origin), 1);
			expect(f.entries()[0]).toMatchObject({ state: "queued", last_error: null });
			expect(f.db.work.workAttemptOpen()).toHaveLength(0);
			expect(f.port.sends).toHaveLength(0);
			releaseBind();
			const outcome = await direct;
			if (failBind) {
				expect(outcome.error).toBeInstanceOf(Error);
				expect(String(outcome.error)).toContain("bind failed");
			} else {
				if (!outcome.result) throw outcome.error;
				await f.manager.queueSetLimit(originKey(origin), 1);
				expect(f.entries()[0]).toMatchObject({ state: "queued", last_error: null });
				expect(f.port.sends.map((send) => send.text)).toEqual(["task direct"]);
				f.port.complete(outcome.result.opRef, "done");
			}
			// No queue API call here: failure or settlement must wake the pending entry.
			await until(() => f.entries()[0]?.state === "started");
			expect(f.entries()[0]?.last_error).toBeNull();
			expect(f.port.sends.map((send) => send.text)).toEqual(
				failBind ? ["task waiting"] : ["task direct", "task waiting"],
			);
			expect(f.db.work.workAttemptOpen()).toHaveLength(1);
		} finally {
			releaseBind();
			await direct;
		}
	});
}

test("pathless fresh queue work is rejected without persisting an entry or lane", async () => {
	const f = await fixture();
	expect(await f.manager.queueAdd({ name: "pathless", text: "task pathless" })).toMatchObject({
		queued: false,
		reason: expect.stringContaining("cwd or repo"),
	});
	expect(f.entries()).toEqual([]);
	expect(f.db.work.laneJobJson(laneJobIdentity("pathless").jobId)).toBeUndefined();
	expect(f.db.work.workAttemptOpen()).toHaveLength(0);
	expect(f.port.sends).toHaveLength(0);
});

test("pathless queue work reuses an existing settled lane", async () => {
	const f = await fixture();
	f.limit(1);
	const first = await f.start("reusable");
	f.port.complete(first.opRef, "done");
	await until(() => f.db.work.workAttemptOpen().length === 0);
	const queued = await f.manager.queueAdd({ name: "reusable", text: "reuse settled lane" });
	if (!queued.queued) throw new Error(queued.reason);
	expect(f.entries()[0]).toMatchObject({ id: queued.id, state: "started", last_error: null });
	expect(f.port.sends).toHaveLength(2);
	expect(f.port.sends[1]).toMatchObject({
		sessionId: first.sessionId,
		repo: f.directory,
		opRef: `gw-work-queue-${queued.id}`,
		text: "reuse settled lane",
	});
	expect(f.db.bindings.workLaneRows()).toHaveLength(1);
	expect(f.db.work.workAttemptOpen()).toHaveLength(1);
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

test("repo and base queue admission retries the persisted checkout exactly once after restart", async () => {
	const f = await fixture();
	const repo = join(f.directory, "repo");
	await mkdir(repo);
	const git = (cwd: string, ...args: string[]) => {
		const result = Bun.spawnSync(["git", "-C", cwd, ...args], {
			env: {
				...process.env,
				GIT_AUTHOR_NAME: "t",
				GIT_AUTHOR_EMAIL: "t@t",
				GIT_COMMITTER_NAME: "t",
				GIT_COMMITTER_EMAIL: "t@t",
			},
			stdout: "pipe",
			stderr: "pipe",
		});
		if (result.exitCode !== 0) throw new Error(result.stderr.toString());
		return result.stdout.toString().trim();
	};
	git(repo, "init", "-q", "-b", "queue-base");
	git(repo, "commit", "-q", "--allow-empty", "-m", "initial");
	const baseSha = git(repo, "rev-parse", "HEAD");
	const name = "repo-retry";
	const bind = f.port.bind.bind(f.port);
	const bindRepos: string[] = [];
	f.port.bind = async (input) => {
		if (input.originKey === workSessionKey(name)) {
			bindRepos.push(input.repo);
			if (bindRepos.length === 1) throw new Error("injected queue bind failure");
		}
		return bind(input);
	};
	expect(await f.manager.queueAdd({ name, text: "task repo-retry", repo, base: "queue-base" })).toMatchObject({
		queued: true,
	});
	const entry = f.entries()[0]!;
	expect(entry).toMatchObject({ state: "queued", repo, base_ref: "queue-base" });
	expect(entry.last_error).toContain("bind failed");
	expect(f.port.sends).toHaveLength(0);
	expect(bindRepos).toHaveLength(1);
	const jobId = laneJobIdentity(name).jobId;
	const persisted = f.db.work.laneJobJson(jobId);
	if (!persisted) throw new Error("missing retained checkout job");
	const job = JSON.parse(persisted);
	const checkout = job.lane.worktreePath;
	expect(checkout).toBe(bindRepos[0]);
	expect(git(checkout, "rev-parse", "HEAD")).toBe(baseSha);
	const marker = join(checkout, "retained.txt");
	await writeFile(marker, "keep this checkout");
	git(repo, "commit", "-q", "--allow-empty", "-m", "advance base after failed bind");
	expect(git(repo, "rev-parse", "HEAD")).not.toBe(baseSha);

	await f.restart();
	await until(() => f.entries()[0]?.state === "started");
	await f.manager.recover();
	await f.manager.queueSetLimit(originKey(origin), 1);
	expect(f.entries()[0]).toMatchObject({ id: entry.id, state: "started", last_error: null });
	expect(bindRepos).toEqual([checkout, checkout]);
	expect(f.port.sends).toHaveLength(1);
	expect(f.port.sends[0]?.opRef).toBe(`gw-work-queue-${entry.id}`);
	const resumed = f.db.work.laneJobJson(jobId);
	if (!resumed) throw new Error("missing resumed checkout job");
	expect(JSON.parse(resumed).lane).toEqual(job.lane);
	expect(git(checkout, "rev-parse", "HEAD")).toBe(baseSha);
	expect(await readFile(marker, "utf8")).toBe("keep this checkout");
	expect(f.db.inbox.messageExists(`work-queue:${entry.id}`)).toBe(true);
});

test("stop awaits background queue admission while bind is blocked", async () => {
	const f = await fixture();
	f.seed("invalid/name");
	const id = f.seed("blocked");
	await f.manager.queueSetLimit(originKey(origin), 1);
	expect(f.entries()[0]?.last_error).toBeTruthy();
	const bind = f.port.bind.bind(f.port);
	let releaseBind!: () => void;
	const blocked = new Promise<void>((resolve) => {
		releaseBind = resolve;
	});
	let bindEntered = false;
	f.port.bind = async (input) => {
		if (input.originKey === workSessionKey("blocked")) {
			bindEntered = true;
			await blocked;
		}
		return bind(input);
	};
	let stopping: Promise<void> | undefined;
	try {
		// Removing the failed head schedules a drain not owned by a foreground admission or observer.
		expect(await f.manager.queueRemove(originKey(origin), "invalid/name")).toEqual({ removed: true });
		await until(() => bindEntered);
		let stopped = false;
		stopping = f.manager.stop().then(() => {
			stopped = true;
		});
		await Bun.sleep(25);
		expect(stopped).toBe(false);
		expect(f.entries()[1]).toMatchObject({ id, state: "queued", last_error: null });
		expect(f.port.sends).toHaveLength(0);
	} finally {
		releaseBind();
		await stopping;
	}
	expect(f.entries()[1]).toMatchObject({ id, state: "queued" });
	expect(f.entries()[1]?.last_error).toContain("gateway is stopping");
	expect(f.port.sends).toHaveLength(0);
	expect(f.db.inbox.messageExists(`work-queue:${id}`)).toBe(false);
});

test("authority cutover quarantines pending queue entries across startup until explicitly resubmitted", async () => {
	const f = await fixture();
	const id = f.seed("old");
	expect(f.db.inspectBrokerAuthority().openWork).toBe(1);
	expect(f.db.core.collectOpenWork("replayable").work.queued).toMatchObject([{ id, name: "old" }]);
	const cutover = {
		expectedAuthority: null,
		targetAuthority: { canonicalAgentDir: "/tmp/new-agent", identity: "new-broker" },
		evidence: "verified backup",
	};
	expect(() => f.db.transaction((tx) => f.db.bindings.cutoverBrokerAuthority(tx, cutover))).toThrow("old_work_open");
	const cutoverId = f.db.transaction((tx) =>
		f.db.bindings.cutoverBrokerAuthority(tx, { ...cutover, disposition: "quarantine" }),
	);
	await f.restart();
	await f.manager.queueSetLimit(originKey(origin), 1);
	expect(f.port.sends).toHaveLength(0);
	expect(f.db.inspectBrokerAuthority().openWork).toBe(0);
	expect(f.db.core.collectOpenWork("replayable").work.queued).toEqual([]);
	expect(f.db.core.collectOpenWork("quarantined").work.queued).toMatchObject([{ id, cutoverId }]);
	const quarantinedEntries = f.entries();
	expect(await f.manager.queueAdd({ name: "old", text: "task reviewed", cwd: f.directory })).toEqual({
		queued: false,
		reason: "remove the quarantined queue entry before resubmitting this name",
	});
	expect(f.port.sends).toHaveLength(0);
	expect(f.entries()).toEqual(quarantinedEntries);
	expect(await f.manager.queueRemove(originKey(origin), "old")).toEqual({ removed: true });
	const reviewed = await f.manager.queueAdd({ name: "old", text: "task reviewed", cwd: f.directory });
	if (!reviewed.queued) throw new Error(reviewed.reason);
	expect(reviewed.id).not.toBe(id);
	expect(f.port.sends.map((send) => send.text)).toEqual(["task reviewed"]);
	expect(f.port.sends[0]?.opRef).toBe(`gw-work-queue-${reviewed.id}`);
});

test("removing a failed FIFO head wakes only its origin without another trigger", async () => {
	const f = await fixture();
	f.seed("invalid/name");
	f.seed("eligible");
	f.seed("unrelated", otherOrigin);
	await f.manager.queueSetLimit(originKey(origin), 1);
	expect(f.entries()[0]?.last_error).toBeTruthy();
	expect(await f.manager.queueRemove(originKey(origin), "invalid/name")).toEqual({ removed: true });
	await until(() => f.entries()[1]?.state === "started");
	expect(f.port.sends.map((send) => send.text)).toEqual(["task eligible"]);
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

test("a queue entry held by live helper jobs stays queued and starts after they finish", async () => {
	const f = await fixture();
	f.limit(1);
	const first = await f.start("a");
	f.port.hostJobs.set(first.sessionId, [{ id: "queue-helper", type: "task", label: "still running" }]);
	f.seed("a");
	f.port.complete(first.opRef, "done");
	await until(() => f.db.work.workAttemptGet(first.opRef)?.settledAt != null);

	// A held start is not an admission failure: the entry keeps its place with no error.
	await f.manager.queueSetLimit(originKey(origin), 1);
	expect(f.entries()[0]?.state).toBe("queued");
	expect(f.entries()[0]?.last_error).toBeNull();
	expect(f.port.sends).toHaveLength(1);

	// The bounded recheck drains the queue once the blocking helper is gone.
	f.port.hostJobs.set(first.sessionId, []);
	await until(() => f.entries()[0]?.state === "started");
	expect(f.entries()[0]?.last_error).toBeNull();
	expect(f.port.sends).toHaveLength(2);
	expect(f.port.sends[1]?.text).toBe("task a");
});

test("a queue entry whose helper-job query failed stays queued without an error", async () => {
	const f = await fixture();
	f.limit(1);
	const first = await f.start("a");
	f.port.hostJobs.set(first.sessionId, new Error("runtime.jobs.list timed out"));
	f.seed("a");
	f.port.complete(first.opRef, "done");
	await until(() => f.db.work.workAttemptGet(first.opRef)?.settledAt != null);

	await f.manager.queueSetLimit(originKey(origin), 1);
	expect(f.entries()[0]?.state).toBe("queued");
	expect(f.entries()[0]?.last_error).toBeNull();
	expect(f.port.sends).toHaveLength(1);

	f.port.hostJobs.set(first.sessionId, []);
	await until(() => f.entries()[0]?.state === "started");
	expect(f.port.sends).toHaveLength(2);
});
