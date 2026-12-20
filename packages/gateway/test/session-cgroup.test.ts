import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, rmdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { CliRunner } from "@gajae-gateway/subsession";
import {
	parseSessionCgroupRecord,
	SessionCgroupManager,
	sessionCgroupIdentity,
	sessionCgroupMetaKey,
} from "../src/orchestrator/session-cgroup";
import { BrokerSessionPort, WORK_LANE_SCOPE_ENV, workLaneScopeToken } from "../src/orchestrator/session-port";
import { TailRunner } from "../src/orchestrator/tail-runner";
import { Store } from "../src/store";
import { noRelay } from "./session-port.fake";

function shellQuote(value: string): string {
	return `'${value.replaceAll("'", "'\\''")}'`;
}

async function probeDelegatedCgroup(): Promise<SessionCgroupManager | undefined> {
	const manager = await SessionCgroupManager.discover();
	if (manager === undefined) return undefined;
	const probe = join(manager.basePath, `gajaeway-probe-${process.pid}-${randomUUID()}`);
	try {
		await mkdir(probe, { mode: 0o700 });
		await readFile(join(probe, "cgroup.events"), "utf8");
		await writeFile(join(probe, "cgroup.kill"), "1\n", "utf8");
		await rmdir(probe);
		return manager;
	} catch {
		await rmdir(probe).catch(() => undefined);
		return undefined;
	}
}

const cgroups = await probeDelegatedCgroup();
const cgroupTest = test.skipIf(cgroups === undefined);

async function waitFor(condition: () => boolean | Promise<boolean>, timeoutMs = 5_000): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (await condition()) return;
		await Bun.sleep(25);
	}
	throw new Error("condition did not become true");
}

function processAlive(pid: number): boolean {
	try {
		const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
		const close = stat.lastIndexOf(")");
		if (close >= 0 && stat.slice(close + 2).startsWith("Z")) return false;
	} catch {
		return false;
	}
	try {
		process.kill(pid, 0);
		return true;
	} catch {
		return false;
	}
}

async function killAndWait(pid: number): Promise<void> {
	if (!processAlive(pid)) return;
	try {
		process.kill(pid, "SIGKILL");
	} catch {
		return;
	}
	await waitFor(() => !processAlive(pid)).catch(() => undefined);
}

async function removeCgroup(manager: SessionCgroupManager, path: string | undefined): Promise<void> {
	if (path === undefined) return;
	await rmdir(path).catch(() => undefined);
	if (existsSync(path)) {
		await writeFile(join(path, "cgroup.kill"), "1\n").catch(() => undefined);
		await Bun.sleep(25);
		await rmdir(path).catch(() => undefined);
	}
}

test("persisted session cgroup records fail closed when malformed", () => {
	expect(parseSessionCgroupRecord(undefined)).toBeUndefined();
	expect(parseSessionCgroupRecord("not json")).toBeUndefined();
	expect(parseSessionCgroupRecord(JSON.stringify({ version: 1, path: "/tmp/x", dev: 1, ino: 2 }))).toBeUndefined();
	expect(
		parseSessionCgroupRecord(
			JSON.stringify({ version: 2, provenance: "retrospective", path: "/tmp/x", dev: 1, ino: 2 }),
		),
	).toBeUndefined();
	expect(
		parseSessionCgroupRecord(JSON.stringify({ version: 2, provenance: "launch", path: "relative", dev: 1, ino: 2 })),
	).toBeUndefined();
	expect(
		parseSessionCgroupRecord(JSON.stringify({ version: 2, provenance: "launch", path: "/tmp/x", dev: -1, ino: 2 })),
	).toBeUndefined();
	expect(
		parseSessionCgroupRecord(JSON.stringify({ version: 2, provenance: "launch", path: "/tmp/x", dev: 1, ino: 2 })),
	).toEqual({
		version: 2,
		provenance: "launch",
		path: "/tmp/x",
		dev: 1,
		ino: 2,
	});
});

cgroupTest("a session cgroup migrates existing descendants and kills detached descendants emptied", async () => {
	const manager = cgroups!;
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-cgroup-"));
	const sleep = Bun.which("sleep") ?? "/bin/sleep";
	const ready = join(directory, "ready");
	const trigger = join(directory, "trigger");
	const detachedFile = join(directory, "detached.pid");
	const scopeToken = randomUUID();
	let host: ReturnType<typeof Bun.spawn> | undefined;
	let scoped: ReturnType<typeof Bun.spawn> | undefined;
	let recordPath: string | undefined;
	try {
		const script = [
			"set -e",
			`while :; do`,
			`  if [ -f ${shellQuote(trigger)} ] && [ ! -f ${shellQuote(ready)} ]; then`,
			`    ( setsid sh -c ${shellQuote(`cd /; echo $$ > ${shellQuote(detachedFile)}; exec env -i ${shellQuote(sleep)} 300`)} </dev/null >/dev/null 2>&1 & )`,
			`    : > ${shellQuote(ready)}`,
			"  fi",
			"  sleep 0.05",
			"done",
		].join("\n");
		host = Bun.spawn(["sh", "-c", script, "sdk session-host-internal"], {
			stdout: "ignore",
			stderr: "ignore",
		});
		scoped = Bun.spawn([sleep, "300"], {
			env: { ...process.env, [WORK_LANE_SCOPE_ENV]: scopeToken },
			stdout: "ignore",
			stderr: "ignore",
		});
		await waitFor(() => processAlive(host!.pid) && processAlive(scoped!.pid));
		const record = await manager.contain({
			identity: sessionCgroupIdentity(directory, "migrate-existing"),
			hostPid: host.pid,
			scope: { envName: WORK_LANE_SCOPE_ENV, envValue: scopeToken },
		});
		expect(record).toBeDefined();
		recordPath = record?.path;
		expect(recordPath).toBeDefined();
		expect(await manager.isMember(record!, host.pid)).toBe(true);
		expect(await manager.isMember(record!, scoped.pid)).toBe(true);

		await writeFile(trigger, "go\n");
		await waitFor(() => existsSync(ready) && existsSync(detachedFile));
		let detachedPid = 0;
		await waitFor(async () => {
			const raw = await readFile(detachedFile, "utf8").catch(() => "");
			detachedPid = Number(raw.trim());
			return Number.isSafeInteger(detachedPid) && detachedPid > 1;
		});
		await waitFor(() => processAlive(detachedPid));
		expect(await manager.isMember(record!, detachedPid)).toBe(true);

		expect(await manager.terminateAndVerify(record!)).toBe(true);
		expect(processAlive(host.pid)).toBe(false);
		expect(processAlive(scoped.pid)).toBe(false);
		expect(processAlive(detachedPid)).toBe(false);
		expect(await manager.verify(record!)).toBe(true);
		expect(await manager.isMember(record!, host.pid)).toBe(false);
	} finally {
		if (host !== undefined) await killAndWait(host.pid);
		if (scoped !== undefined) await killAndWait(scoped.pid);
		if (recordPath !== undefined) await removeCgroup(manager, recordPath);
		await rm(directory, { recursive: true, force: true });
	}
});

cgroupTest("containment refuses unavailable boundaries and malformed records", async () => {
	const manager = cgroups!;
	const record = await manager.contain({
		identity: sessionCgroupIdentity("missing-boundary", randomUUID()),
		hostPid: 2_147_000_000,
	});
	expect(record).toBeUndefined();
	const bogus = {
		version: 2 as const,
		provenance: "launch" as const,
		path: join(manager.basePath, "does-not-exist"),
		dev: 0,
		ino: 0,
	};
	expect(await manager.verify(bogus)).toBe(false);
	expect(await manager.terminateAndVerify(bogus)).toBe(false);
});

cgroupTest("BrokerSessionPort binds work-lane hosts into a cgroup and proves containment across restart", async () => {
	const manager = cgroups!;
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-bind-"));
	const home = join(directory, "home");
	const repo = join(directory, "repo");
	await mkdir(home, { recursive: true });
	await mkdir(repo, { recursive: true });
	const sleep = Bun.which("sleep") ?? "/bin/sleep";
	let host: ReturnType<typeof Bun.spawn> | undefined;
	let recordPath: string | undefined;
	const database = await Store.open(join(directory, "gateway.sqlite"));
	const authority = { canonicalAgentDir: home, identity: `gjc:${home}` };
	database.transaction((tx) =>
		database.bindings.initializeAuthority(tx, authority, database.inspectBrokerAuthority().populated),
	);
	try {
		const loop = "while :; do sleep 1; done";
		host = Bun.spawn(["sh", "-c", loop, "sdk session-host-internal"], { stdout: "ignore", stderr: "ignore" });
		await waitFor(() => processAlive(host!.pid));
		const sessionId = "s-bind";
		const run: CliRunner = async (args) => {
			if (args.includes("session.create")) {
				return {
					exitCode: 0,
					stdout: JSON.stringify({ ok: true, result: { sessionId } }),
					stderr: "",
				};
			}
			if (args.includes("inspect")) {
				return {
					exitCode: 0,
					stdout: JSON.stringify({
						ok: true,
						result: {
							session: {
								sessionId,
								live: true,
								deleted: false,
								pid: host!.pid,
								locator: { cwd: repo },
							},
						},
					}),
					stderr: "",
				};
			}
			throw new Error(`unexpected command ${args.join(" ")}`);
		};
		const port = new BrokerSessionPort({
			database,
			authority,
			gatewayHome: home,
			cli: run,
			tailRunner: new TailRunner({ stream: noRelay, repo }),
			sleep: async () => {},
			sessionCgroups: manager,
		});
		const binding = await port.bind({ originKey: "work/task/bind-lane", epoch: 0, repo });
		expect(binding.sessionId).toBe(sessionId);
		const metaKey = sessionCgroupMetaKey(authority.canonicalAgentDir, sessionId);
		const record = parseSessionCgroupRecord(database.core.metaGet(metaKey));
		expect(record).toBeDefined();
		expect(record?.provenance).toBe("launch");
		recordPath = record?.path;
		expect(await manager.isMember(record!, host.pid)).toBe(true);

		// A fresh port instance over the same durable database/record proves the
		// persisted boundary terminates and empties the cgroup.
		const restarted = new BrokerSessionPort({
			database,
			authority,
			gatewayHome: home,
			cli: run,
			tailRunner: new TailRunner({ stream: noRelay, repo }),
			sleep: async () => {},
			sessionCgroups: manager,
		});
		expect(await restarted.hostWritersContainmentProven({ sessionId, repo })).toBe(true);
		expect(processAlive(host.pid)).toBe(false);
		expect(await manager.isMember(record!, host.pid)).toBe(false);
	} finally {
		if (host !== undefined) await killAndWait(host.pid);
		if (recordPath !== undefined) await removeCgroup(manager, recordPath);
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

cgroupTest("reusing a live work host without launch provenance does not persist containment proof", async () => {
	const manager = cgroups!;
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-retrospective-"));
	const home = join(directory, "home");
	const repo = join(directory, "repo");
	await mkdir(home, { recursive: true });
	await mkdir(repo, { recursive: true });
	let host: ReturnType<typeof Bun.spawn> | undefined;
	const database = await Store.open(join(directory, "gateway.sqlite"));
	const authority = { canonicalAgentDir: home, identity: `gjc:${home}` };
	database.transaction((tx) =>
		database.bindings.initializeAuthority(tx, authority, database.inspectBrokerAuthority().populated),
	);
	try {
		const loop = "while :; do sleep 1; done";
		host = Bun.spawn(["sh", "-c", loop, "sdk session-host-internal"], { stdout: "ignore", stderr: "ignore" });
		await waitFor(() => processAlive(host!.pid));
		const sessionId = "s-retrospective";
		const originKey = "work/task/retrospective-lane";
		const owned = database.transaction((tx) =>
			database.bindings.recordOwnedBinding(tx, {
				authority,
				sessionId,
				originKey,
				epoch: 0,
				repo,
			}),
		);
		expect(owned).toBe(true);
		database.core.metaSet(`session_principal_delivered:${originKey}`, `0:${sessionId}`);
		const run: CliRunner = async (args) => {
			if (!args.includes("inspect")) throw new Error(`unexpected command ${args.join(" ")}`);
			return {
				exitCode: 0,
				stdout: JSON.stringify({
					ok: true,
					result: {
						session: { sessionId, live: true, deleted: false, pid: host!.pid, locator: { cwd: repo } },
					},
				}),
				stderr: "",
			};
		};
		const port = new BrokerSessionPort({
			database,
			authority,
			gatewayHome: home,
			cli: run,
			tailRunner: new TailRunner({ stream: noRelay, repo }),
			sleep: async () => {},
			sessionCgroups: manager,
		});
		await expect(port.bind({ originKey, epoch: 0, repo })).resolves.toMatchObject({ sessionId });
		const metaKey = sessionCgroupMetaKey(authority.canonicalAgentDir, sessionId);
		expect(parseSessionCgroupRecord(database.core.metaGet(metaKey))).toBeUndefined();
		expect(await port.hostWritersContainmentProven({ sessionId, repo })).toBe(false);
		expect(processAlive(host!.pid)).toBe(true);
	} finally {
		if (host !== undefined) await killAndWait(host.pid);
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

cgroupTest("containment proof refuses a live host outside its persisted cgroup without killing it", async () => {
	const manager = cgroups!;
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-session-outside-"));
	const home = join(directory, "home");
	const repo = join(directory, "repo");
	await mkdir(home, { recursive: true });
	await mkdir(repo, { recursive: true });
	const sleep = Bun.which("sleep") ?? "/bin/sleep";
	let contained: ReturnType<typeof Bun.spawn> | undefined;
	let outside: ReturnType<typeof Bun.spawn> | undefined;
	let recordPath: string | undefined;
	const database = await Store.open(join(directory, "gateway.sqlite"));
	const authority = { canonicalAgentDir: home, identity: `gjc:${home}` };
	database.transaction((tx) =>
		database.bindings.initializeAuthority(tx, authority, database.inspectBrokerAuthority().populated),
	);
	try {
		const loop = "while :; do sleep 1; done";
		contained = Bun.spawn(["sh", "-c", loop, "sdk session-host-internal"], { stdout: "ignore", stderr: "ignore" });
		outside = Bun.spawn(["sh", "-c", loop, "sdk session-host-internal"], { stdout: "ignore", stderr: "ignore" });
		await waitFor(() => processAlive(contained!.pid) && processAlive(outside!.pid));
		const sessionId = "s-outside";
		const originKey = "work/task/outside-lane";
		const record = await manager.contain({
			identity: sessionCgroupIdentity(authority.canonicalAgentDir, sessionId),
			hostPid: contained.pid,
			scope: {
				envName: WORK_LANE_SCOPE_ENV,
				envValue: workLaneScopeToken(authority.canonicalAgentDir, originKey),
			},
		});
		expect(record).toBeDefined();
		recordPath = record?.path;
		database.core.metaSet(sessionCgroupMetaKey(authority.canonicalAgentDir, sessionId), JSON.stringify(record));
		const owned = database.transaction((tx) =>
			database.bindings.recordOwnedBinding(tx, {
				authority,
				sessionId,
				originKey,
				epoch: 0,
				repo,
			}),
		);
		expect(owned).toBe(true);
		const run: CliRunner = async (args) => {
			if (!args.includes("inspect")) throw new Error(`unexpected command ${args.join(" ")}`);
			return {
				exitCode: 0,
				stdout: JSON.stringify({
					ok: true,
					result: {
						session: { sessionId, live: true, deleted: false, pid: outside!.pid, locator: { cwd: repo } },
					},
				}),
				stderr: "",
			};
		};
		const port = new BrokerSessionPort({
			database,
			authority,
			cli: run,
			tailRunner: new TailRunner({ stream: noRelay, repo }),
			sleep: async () => {},
			sessionCgroups: manager,
		});
		expect(await port.hostWritersContainmentProven({ sessionId, repo })).toBe(false);
		expect(processAlive(outside!.pid)).toBe(true);
		expect(await manager.isMember(record!, contained.pid)).toBe(true);
	} finally {
		if (contained !== undefined) await killAndWait(contained.pid);
		if (outside !== undefined) await killAndWait(outside.pid);
		if (recordPath !== undefined) await removeCgroup(manager, recordPath);
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});
