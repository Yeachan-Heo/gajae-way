import { describe, expect, test } from "bun:test";
import { realpathSync } from "node:fs";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { compareSemver, parseAgyVersion } from "@gajae-gateway/protocol";
import { AgyClient, parseAgyServerStatus } from "../src/orchestrator/agy-client";
import { GjcCliUnavailableError, isBrokerUnavailable, type SpawnFn } from "../src/orchestrator/broker";
import { CliTurnCancelledError, resolveCliExecutable } from "../src/orchestrator/cli-client";

function makeFakeSpawn(
	handler: (cmd: readonly string[]) => { exitCode: number; stdout?: string; stderr?: string },
): SpawnFn {
	return ((cmd: readonly string[]) => {
		const res = handler(cmd);
		const stdout = new ReadableStream<Uint8Array>({
			start(controller) {
				if (res.stdout) controller.enqueue(new TextEncoder().encode(res.stdout));
				controller.close();
			},
		});
		const stderr = new ReadableStream<Uint8Array>({
			start(controller) {
				if (res.stderr) controller.enqueue(new TextEncoder().encode(res.stderr));
				controller.close();
			},
		});
		return {
			pid: 4242,
			stdout,
			stderr,
			stdin: undefined,
			exited: Promise.resolve(res.exitCode),
			kill() {},
		};
	}) as unknown as SpawnFn;
}

describe("AgyClient", () => {
	test("parseAgyVersion accepts named and bare responses and rejects unrelated output", () => {
		expect(parseAgyVersion("agy 1.6.1\n")).toBe("1.6.1");
		expect(parseAgyVersion("agy version 1.6.0-beta")).toBe("1.6.0-beta");
		expect(parseAgyVersion("agy version 1.6.0-beta.2+build.7")).toBe("1.6.0-beta.2+build.7");
		expect(parseAgyVersion("Antigravity CLI version 1.6.2")).toBe("1.6.2");
		expect(parseAgyVersion("1.6.1\n")).toBe("1.6.1");
		expect(parseAgyVersion("git version 2.99.0\n")).toBeUndefined();
		expect(parseAgyVersion("bun 1.99.0\n")).toBeUndefined();
		expect(compareSemver("1.6.1", "1.6.0")).toBeGreaterThan(0);
		expect(compareSemver("1.5.9", "1.6.0")).toBeLessThan(0);
		expect(compareSemver("1.6.0", "1.6.0")).toBe(0);
		expect(compareSemver("1.6.0-beta", "1.6.0")).toBeLessThan(0);
		expect(compareSemver("1.6.0-beta.2", "1.6.0-beta.10")).toBeLessThan(0);
		expect(compareSemver("1.6.0-beta", "1.6.0-alpha")).toBeGreaterThan(0);
		expect(compareSemver("1.6.0+build.1", "1.6.0+build.2")).toBe(0);
	});

	test("resolveAgyExecutable rejects project dotenv selectors and non-executable files", async () => {
		const cwd = await mkdtemp(join(tmpdir(), "gajaeway-agy-exec-"));
		try {
			const binary = join(cwd, "evil-agy");
			await writeFile(binary, "#!/bin/sh\nexit 0\n", { mode: 0o755 });
			await chmod(binary, 0o755);
			await writeFile(join(cwd, ".env"), `AGY_EXECUTABLE=${binary}\n`);
			expect(() =>
				resolveCliExecutable("agy", undefined, { AGY_EXECUTABLE: binary, PATH: "/usr/bin" }, { cwd }),
			).toThrow("project-declared AGY_EXECUTABLE");

			const plain = join(cwd, "not-executable");
			await writeFile(plain, "not executable", { mode: 0o644 });
			expect(() => resolveCliExecutable("agy", plain, {}, { cwd })).toThrow("not an executable file");

			const trusted = join(cwd, "trusted-agy");
			await writeFile(trusted, "#!/bin/sh\nexit 0\n", { mode: 0o755 });
			await chmod(trusted, 0o755);
			expect(resolveCliExecutable("agy", trusted, {}, { cwd })).toBe(realpathSync(trusted));
		} finally {
			await rm(cwd, { recursive: true, force: true });
		}
	});

	test("spawnTurn shares the bounded pool and queues beyond the turn cap", async () => {
		interface PendingChild {
			readonly resolveExit: (code: number) => void;
		}
		const spawned: PendingChild[] = [];
		const spawn = ((cmd: readonly string[]) => {
			let resolveExit!: (code: number) => void;
			const exited = new Promise<number>((res) => {
				resolveExit = res;
			});
			spawned.push({ resolveExit });
			return {
				pid: 7000 + spawned.length,
				stdout: undefined,
				stderr: undefined,
				stdin: undefined,
				exited,
				kill() {
					resolveExit(143);
				},
				cmd,
			};
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: "/tmp/agy-state-turn-pool",
			serverMode: "embedded",
			maxPoolSize: 4,
			spawn,
		});
		const children = await Promise.all(
			Array.from({ length: 4 }, (_, index) => client.spawnTurn(["turn", String(index)])),
		);
		expect(children).toHaveLength(4);
		expect(spawned).toHaveLength(4);
		const queued = client.spawnTurn(["turn", "queued"]);
		await Bun.sleep(10);
		expect(spawned).toHaveLength(4);
		spawned[0]?.resolveExit(0);
		await queued;
		expect(spawned).toHaveLength(5);
		for (const child of spawned) child.resolveExit(0);
		await client.stop();
	});

	test("spawnTurn drops a queued launch when its signal aborts", async () => {
		const spawned: Array<{ resolveExit: (code: number) => void }> = [];
		const spawn = (() => {
			let resolveExit!: (code: number) => void;
			const exited = new Promise<number>((res) => {
				resolveExit = res;
			});
			spawned.push({ resolveExit });
			return {
				pid: 7100 + spawned.length,
				stdout: undefined,
				stderr: undefined,
				stdin: undefined,
				exited,
				kill() {
					resolveExit(143);
				},
			};
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: "/tmp/agy-state-cancel-turn",
			serverMode: "embedded",
			maxPoolSize: 4,
			spawn,
		});
		const holders = await Promise.all(
			Array.from({ length: 4 }, (_, index) => client.spawnTurn(["turn", String(index)])),
		);
		expect(spawned).toHaveLength(4);

		const controller = new AbortController();
		const queued = client.spawnTurn(["turn", "cancelled"], { signal: controller.signal }).then(
			() => "spawned" as const,
			(error: unknown) => error,
		);
		await Bun.sleep(10);
		expect(spawned).toHaveLength(4);
		controller.abort();
		expect(await queued).toBeInstanceOf(CliTurnCancelledError);

		// A freed slot must not start the cancelled launch.
		spawned[0]?.resolveExit(0);
		await Bun.sleep(10);
		expect(spawned).toHaveLength(4);

		for (const child of holders) child.kill("SIGTERM");
		await client.stop();
	});

	test("health probes bypass persistent worker slots in a saturated pool", async () => {
		const pending: Array<(code: number) => void> = [];
		const readable = (text: string): ReadableStream<Uint8Array> =>
			new ReadableStream<Uint8Array>({
				start(controller) {
					controller.enqueue(new TextEncoder().encode(text));
					controller.close();
				},
			});
		const spawn = ((cmd: readonly string[]) => {
			if (cmd[1] === "server" && cmd[2] === "status") {
				return {
					pid: 8100,
					stdout: readable("Status: running\nPID: 9001\n"),
					stderr: readable(""),
					stdin: undefined,
					exited: Promise.resolve(0),
					kill() {},
				};
			}
			let resolveExit!: (code: number) => void;
			const exited = new Promise<number>((res) => {
				resolveExit = res;
			});
			pending.push(resolveExit);
			return {
				pid: 8200 + pending.length,
				stdout: undefined,
				stderr: undefined,
				stdin: undefined,
				exited,
				kill() {
					resolveExit(143);
				},
			};
		}) as unknown as SpawnFn;
		const outages: string[] = [];
		const unavailableAt: number[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: "/tmp/agy-state-probe-lane",
			serverMode: "attached",
			maxPoolSize: 8,
			healthIntervalMs: 5,
			healthProbeTimeoutMs: 40,
			reconnectBackoff: { initialMs: 5, maxMs: 5 },
			liveOutageLimitMs: 20,
			onLiveOutageExceeded: (detail) => outages.push(detail),
			onUnavailable: (at) => unavailableAt.push(at),
			spawn,
		});
		try {
			await client.start();
			const workers = await Promise.all(
				Array.from({ length: 8 }, (_, index) => client.spawnTurn(["turn", String(index)])),
			);
			expect(workers).toHaveLength(8);
			expect(pending).toHaveLength(8);

			const probes = await Promise.all([client.probeServerStatus(), client.probeServerStatus()]);
			expect(probes.map((status) => status.active)).toEqual([true, true]);
			await Bun.sleep(120);
			expect(client.isAvailable).toBe(true);
			expect(unavailableAt).toEqual([]);
			expect(outages).toEqual([]);
		} finally {
			await client.stop();
		}
	}, 5_000);

	test("parseAgyServerStatus distinguishes active and inactive server states", () => {
		expect(parseAgyServerStatus(0, "Status: inactive\n", "")).toEqual({ active: false, raw: "Status: inactive" });
		expect(parseAgyServerStatus(0, "Status: running\nPID: 12345\n", "")).toEqual({
			active: true,
			pid: 12345,
			raw: "Status: running\nPID: 12345",
		});
		expect(parseAgyServerStatus(1, "", "connection refused").active).toBe(false);
	});

	test("preflight enforces >= 1.6.0 and classifies inactive server as broker_unavailable", async () => {
		let serverActive = false;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: "/tmp/agy-state-test",
			serverMode: "attached",
			spawn: makeFakeSpawn((cmd) => {
				if (cmd[1] === "--version") return { exitCode: 0, stdout: "agy 1.6.1\n" };
				if (cmd[1] === "server" && cmd[2] === "status") {
					return serverActive
						? { exitCode: 0, stdout: "Status: running\nPID: 9001\n" }
						: { exitCode: 0, stdout: "Status: inactive\n" };
				}
				if (cmd[1] === "models") {
					return { exitCode: 0, stdout: "gemini-4-neon-high  Gemini Neon (High)\nclaude-opus-5-5-high  Claude\n" };
				}
				return { exitCode: 1, stderr: "unexpected" };
			}),
		});

		try {
			await client.preflight();
			throw new Error("expected preflight to reject while server inactive");
		} catch (error) {
			expect(isBrokerUnavailable(error)).toBe(true);
		}

		serverActive = true;
		await client.preflight();
		expect(client.runtimeVersion).toBe("1.6.1");
		expect(client.gjcVersion).toBe("1.6.1");

		const generations: number[] = [];
		client.onGeneration((gen) => generations.push(gen));
		await client.start();
		expect(client.isAvailable).toBe(true);
		expect(generations).toEqual([1]);

		const models = await client.listAvailableModels();
		expect(models).toEqual(["gemini-4-neon-high", "claude-opus-5-5-high"]);

		const verdict = await client.judgeLiveness();
		expect(verdict.state).toBe("live");
		await client.stop();
		expect(client.isAvailable).toBe(false);
	});

	test("live outage timer starts after a previously available server becomes unreachable", async () => {
		let serverActive = true;
		const outageHandlerCalls: string[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: "/tmp/agy-state-outage",
			serverMode: "attached",
			healthIntervalMs: 5,
			reconnectBackoff: { initialMs: 5, maxMs: 5 },
			liveOutageLimitMs: 25,
			onLiveOutageExceeded: (detail) => outageHandlerCalls.push(detail),
			spawn: makeFakeSpawn((cmd) => {
				if (cmd[1] === "--version") return { exitCode: 0, stdout: "agy 1.6.1\n" };
				if (cmd[1] === "server" && cmd[2] === "status") {
					return serverActive
						? { exitCode: 0, stdout: "Status: running\nPID: 9001\n" }
						: { exitCode: 0, stdout: "Status: inactive\n" };
				}
				return { exitCode: 1, stderr: "unexpected" };
			}),
		});
		try {
			await client.start();
			expect(client.isAvailable).toBe(true);
			expect(outageHandlerCalls).toHaveLength(0);
			serverActive = false;
			const deadline = Date.now() + 1_500;
			while (outageHandlerCalls.length === 0 && Date.now() < deadline) await Bun.sleep(10);
			expect(outageHandlerCalls.length).toBeGreaterThan(0);
			expect(outageHandlerCalls[0]).toContain("agy server unreachable");
		} finally {
			await client.stop();
		}
	}, 5_000);

	test("stop rejects queued commands instead of granting slots after shutdown", async () => {
		const spawnCalls: string[][] = [];
		const spawn = ((cmd: readonly string[]) => {
			spawnCalls.push([...cmd]);
			let resolveExit!: (code: number) => void;
			const exited = new Promise<number>((res) => {
				resolveExit = res;
			});
			return {
				pid: 5000 + spawnCalls.length,
				stdout: undefined,
				stderr: undefined,
				stdin: undefined,
				exited,
				kill() {
					resolveExit(143);
				},
			};
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: "/tmp/agy-state-stop-queue",
			serverMode: "embedded",
			maxPoolSize: 4,
			spawn,
		});
		const inflight = Array.from({ length: 4 }, (_, index) =>
			client.runCommand(["hold", String(index)], { timeoutMs: 60_000 }),
		);
		while (spawnCalls.length < 4) await Bun.sleep(1);
		const queued = client.runCommand(["queued"], { timeoutMs: 60_000 }).then(
			() => "resolved" as const,
			(error: unknown) => error,
		);
		await Bun.sleep(1);
		await client.stop();
		const outcome = await queued;
		expect(outcome).toBeInstanceOf(GjcCliUnavailableError);
		expect(isBrokerUnavailable(outcome)).toBe(true);
		expect(spawnCalls).toHaveLength(4);
		expect(spawnCalls.some((cmd) => cmd[1] === "queued")).toBe(false);
		await Promise.allSettled(inflight);
	});

	test("preflight rejects agy < 1.6.0 as permanent error (not broker_unavailable)", async () => {
		for (const version of ["agy 1.5.2\n", "agy 1.6.0-beta\n", "1.5.2\n"]) {
			const client = new AgyClient({
				executable: "/usr/local/bin/agy",
				stateDir: "/tmp/agy-state-old",
				serverMode: "embedded",
				spawn: makeFakeSpawn(() => ({ exitCode: 0, stdout: version })),
			});
			try {
				await client.preflight();
				throw new Error(`expected version rejection for ${version.trim()}`);
			} catch (error) {
				expect(isBrokerUnavailable(error)).toBe(false);
				expect((error as Error).message).toContain("requires agy >= 1.6.0");
				expect((error as Error).message).toContain(version.replace(/^agy /, "").trim());
			}
		}
	});

	test("preflight accepts named and AGY-help-confirmed bare versions and rejects unrelated bare versions", async () => {
		const agyHelp =
			"Usage of agy:\n  --input-format  text or stream-json\n  --output-format  text, json, or stream-json\n";
		for (const version of ["agy 1.6.1\n", "1.6.1\n"]) {
			const calls: string[] = [];
			const client = new AgyClient({
				executable: "/usr/local/bin/agy",
				stateDir: "/tmp/agy-state-confirm",
				serverMode: "embedded",
				spawn: makeFakeSpawn((cmd) => {
					calls.push(cmd.slice(1).join(" "));
					if (cmd[1] === "--version") return { exitCode: 0, stdout: version };
					if (cmd[1] === "--help") return { exitCode: 0, stdout: agyHelp };
					return { exitCode: 1, stderr: "unexpected" };
				}),
			});
			await client.preflight();
			expect(client.runtimeVersion).toBe("1.6.1");
			expect(calls).toEqual(version.startsWith("agy ") ? ["--version"] : ["--version", "--help"]);
		}

		const unrelated = new AgyClient({
			executable: "/usr/local/bin/not-agy",
			stateDir: "/tmp/agy-state-unrelated",
			serverMode: "embedded",
			spawn: makeFakeSpawn((cmd) => {
				if (cmd[1] === "--version") return { exitCode: 0, stdout: "1.6.1\n" };
				if (cmd[1] === "--help") return { exitCode: 0, stdout: "Usage: unrelated-tool\n  --version  print version\n" };
				return { exitCode: 1, stderr: "unexpected" };
			}),
		});
		try {
			await unrelated.preflight();
			throw new Error("expected bare version-only executable to be rejected");
		} catch (error) {
			expect(isBrokerUnavailable(error)).toBe(false);
			expect((error as Error).message).toContain("agy runtime preflight failed: invalid version response");
		}
	});
});
