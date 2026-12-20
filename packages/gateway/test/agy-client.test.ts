import { describe, expect, test } from "bun:test";
import { AgyClient, compareSemver, parseAgyServerStatus, parseAgyVersion } from "../src/orchestrator/agy-client";
import { GjcCliUnavailableError, isBrokerUnavailable, type SpawnFn } from "../src/orchestrator/broker";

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
	test("parseAgyVersion and compareSemver", () => {
		expect(parseAgyVersion("1.6.1\n")).toBe("1.6.1");
		expect(parseAgyVersion("agy version 1.6.0-beta")).toBe("1.6.0");
		expect(compareSemver("1.6.1", "1.6.0")).toBeGreaterThan(0);
		expect(compareSemver("1.5.9", "1.6.0")).toBeLessThan(0);
		expect(compareSemver("1.6.0", "1.6.0")).toBe(0);
	});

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
				if (cmd[1] === "--version") return { exitCode: 0, stdout: "1.6.1\n" };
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
				if (cmd[1] === "--version") return { exitCode: 0, stdout: "1.6.1\n" };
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
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: "/tmp/agy-state-old",
			serverMode: "embedded",
			spawn: makeFakeSpawn(() => ({ exitCode: 0, stdout: "1.5.2\n" })),
		});
		try {
			await client.preflight();
			throw new Error("expected version rejection");
		} catch (error) {
			expect(isBrokerUnavailable(error)).toBe(false);
			expect((error as Error).message).toContain("requires agy >= 1.6.0");
		}
	});
});
