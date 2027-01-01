import { afterEach, expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import {
	acquireLease,
	homeLayout,
	readGatewayServingMarker,
	readLeaseOwner,
	writeGatewayServingMarker,
	writeGatewayStoppingMarker,
} from "@gajae-gateway/home";
import {
	GATEWAY_STARTING_GRACE_MS,
	GATEWAY_STOPPING_GRACE_MS,
	probeGatewayStatus,
	readGatewayStatus,
} from "../src/gateway-status";
import {
	decideHealthcheck,
	HEALTHCHECK_FAILURE_THRESHOLD,
	HEALTHCHECK_MAX_RESTARTS_PER_WINDOW,
	HEALTHCHECK_RESTART_BACKOFF_MS,
	HEALTHCHECK_RESTART_WINDOW_MS,
	type HealthcheckState,
	loadHealthcheckState,
	runHealthcheck,
} from "../src/healthcheck";
import { restartGatewayService } from "../src/main";

let directory = "";
let lease: Awaited<ReturnType<typeof acquireLease>> | undefined;
afterEach(async () => {
	await lease?.release();
	lease = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

const emptyState: HealthcheckState = {
	consecutiveFailures: 0,
	restartTimes: [],
	lastSuccessAt: null,
	observedAtMs: null,
	observedUptimeMs: null,
};

async function loadState(path: string): Promise<HealthcheckState> {
	const loaded = await loadHealthcheckState(path);
	if (loaded.kind === "invalid") throw new Error(`unexpected invalid healthcheck state: ${loaded.reason}`);
	return loaded.state;
}

test("status probe reports a live booting gateway as degraded starting instead of timing out", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-"));
	lease = await acquireLease(directory, "gateway");
	const socketPath = join(directory, "gateway.sock");
	const started = performance.now();
	const status = await readGatewayStatus(socketPath, directory);
	expect(performance.now() - started).toBeLessThan(1_000);
	expect(status).toMatchObject({
		pid: process.pid,
		lifecycle: "starting",
		readiness: { ready: false, state: "degraded", failure: null },
		sessions: { active: 0 },
	});
	expect(status.readiness?.reason).toContain("gateway_starting");
	const probe = await probeGatewayStatus(socketPath, directory, 1_000);
	expect(probe.outcome).toBe("healthy");
	expect(probe.status?.lifecycle).toBe("starting");
});

test("status probe fails a stalled pre-listener boot past the startup grace", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-stalled-"));
	lease = await acquireLease(directory, "gateway");
	const socketPath = join(directory, "gateway.sock");
	await writeFile(
		homeLayout(directory).lease("gateway"),
		`${JSON.stringify({
			pid: process.pid,
			token: lease.token,
			startedAt: new Date(Date.now() - GATEWAY_STARTING_GRACE_MS - 1_000).toISOString(),
		})}\n`,
	);
	const probe = await probeGatewayStatus(socketPath, directory, 1_000);
	expect(probe.outcome).toBe("failed");
	expect(probe.error).toContain("gateway starting probe timed out");
	await expect(
		readGatewayStatus(socketPath, directory, {
			negotiationTimeoutMs: 50,
			requestTimeoutMs: 50,
			connectDeadlineMs: 50,
		}),
	).rejects.toThrow("gateway starting probe timed out");
});

test("CLI status emits the starting fallback and healthcheck dry-run as JSON", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-e2e-"));
	const socketPath = join(directory, "gateway.sock");
	const statePath = join(directory, "healthcheck.json");
	const cli = join(import.meta.dir, "../src/main.ts");
	const cwd = join(import.meta.dir, "../../..");
	const env = { ...process.env, GAJAEWAY_HOME: directory, GAJAEWAY_HEALTHCHECK_STATE: statePath };

	const cold = Bun.spawn([process.execPath, cli, "healthcheck", "--dry-run", "--json", "--timeout-ms", "100"], {
		cwd,
		env,
		stdout: "pipe",
		stderr: "pipe",
	});
	const [coldOut, coldErr, coldCode] = await Promise.all([
		new Response(cold.stdout).text(),
		new Response(cold.stderr).text(),
		cold.exited,
	]);
	expect(coldCode, coldErr).toBe(0);
	expect(JSON.parse(coldOut.trim())).toMatchObject({ decision: { action: "wait" }, restarted: false });
	await expect(readFile(statePath, "utf8")).rejects.toThrow();

	lease = await acquireLease(directory, "gateway");
	const status = Bun.spawn([process.execPath, cli, "--socket", socketPath, "status"], {
		cwd,
		env,
		stdout: "pipe",
		stderr: "pipe",
	});
	const [statusOut, statusErr, statusCode] = await Promise.all([
		new Response(status.stdout).text(),
		new Response(status.stderr).text(),
		status.exited,
	]);
	expect(statusCode, statusErr).toBe(0);
	expect(JSON.parse(statusOut.trim())).toMatchObject({ lifecycle: "starting", pid: process.pid });

	const ready = Bun.spawn([process.execPath, cli, "--socket", socketPath, "status", "--ready"], {
		cwd,
		env,
		stdout: "pipe",
		stderr: "pipe",
	});
	const [readyOut, readyErr, readyCode] = await Promise.all([
		new Response(ready.stdout).text(),
		new Response(ready.stderr).text(),
		ready.exited,
	]);
	expect(readyCode, readyErr).toBe(1);
	expect(JSON.parse(readyOut.trim())).toMatchObject({ lifecycle: "starting", readiness: { ready: false } });
});

test("running status observation records the lease so a later marker-less drain is recognized", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-observe-"));
	lease = await acquireLease(directory, "gateway");
	const socketPath = join(directory, "gateway.sock");
	const listener = Bun.listen<{ buffer: string }>({
		unix: socketPath,
		socket: {
			open(socket) {
				socket.data = { buffer: "" };
			},
			data(socket, data) {
				socket.data.buffer += Buffer.from(data).toString("utf8");
				let newline = socket.data.buffer.indexOf("\n");
				while (newline >= 0) {
					const line = socket.data.buffer.slice(0, newline);
					socket.data.buffer = socket.data.buffer.slice(newline + 1);
					const frame = JSON.parse(line) as { type: string; id?: string };
					if (frame.type === "hello")
						socket.write(`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`);
					else if (frame.type === "request")
						socket.write(
							`${JSON.stringify({
								v: "0.1",
								type: "response",
								id: frame.id,
								result: {
									profileVersion: "1.0",
									capabilities: [],
									pid: process.pid,
									startedAt: new Date().toISOString(),
									schemaVersion: 1,
									readiness: {
										ready: true,
										state: "ready",
										windowMs: 0,
										failureThreshold: 0,
										reason: null,
										failure: null,
									},
									sessions: { active: 0 },
								},
							})}\n`,
						);
					newline = socket.data.buffer.indexOf("\n");
				}
			},
		},
	});
	try {
		const status = await readGatewayStatus(socketPath, directory);
		expect(status.lifecycle).toBeUndefined();
		expect(await readGatewayServingMarker(directory)).toMatchObject({ pid: process.pid, token: lease.token });
	} finally {
		listener.stop(true);
	}
});

test("running status observation skips the serving marker when the lease token changes mid-request", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-recycled-pid-"));
	lease = await acquireLease(directory, "gateway");
	const predecessorToken = lease.token;
	const socketPath = join(directory, "gateway.sock");
	let successorToken: string | undefined;
	const statusPayload = {
		profileVersion: "1.0",
		capabilities: [],
		pid: process.pid,
		startedAt: new Date().toISOString(),
		schemaVersion: 1,
		readiness: {
			ready: true,
			state: "ready",
			windowMs: 0,
			failureThreshold: 0,
			reason: null,
			failure: null,
		},
		sessions: { active: 0 },
	};
	const listener = Bun.listen<{ buffer: string }>({
		unix: socketPath,
		socket: {
			open(socket) {
				socket.data = { buffer: "" };
			},
			data(socket, data) {
				socket.data.buffer += Buffer.from(data).toString("utf8");
				let newline = socket.data.buffer.indexOf("\n");
				while (newline >= 0) {
					const line = socket.data.buffer.slice(0, newline);
					socket.data.buffer = socket.data.buffer.slice(newline + 1);
					const frame = JSON.parse(line) as { type: string; id?: string };
					if (frame.type === "hello")
						socket.write(`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`);
					else if (frame.type === "request") {
						void (async () => {
							const current = lease;
							if (!current) return;
							await current.release();
							lease = await acquireLease(directory, "gateway");
							successorToken = lease.token;
							socket.write(`${JSON.stringify({ v: "0.1", type: "response", id: frame.id, result: statusPayload })}\n`);
						})();
					}
					newline = socket.data.buffer.indexOf("\n");
				}
			},
		},
	});
	try {
		const status = await readGatewayStatus(socketPath, directory);
		expect(status.lifecycle).toBeUndefined();
		expect(successorToken).toBeDefined();
		expect(successorToken).not.toBe(predecessorToken);
		expect(await readGatewayServingMarker(directory)).toBeUndefined();
	} finally {
		listener.stop(true);
	}
});

test("CLI status --ready exits 0 only for a running readiness.ready gateway", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-ready-"));
	const socketPath = join(directory, "gateway.sock");
	const cli = join(import.meta.dir, "../src/main.ts");
	const cwd = join(import.meta.dir, "../../..");
	const env = { ...process.env, GAJAEWAY_HOME: directory };
	let ready = false;
	const listener = Bun.listen<{ buffer: string }>({
		unix: socketPath,
		socket: {
			open(socket) {
				socket.data = { buffer: "" };
			},
			data(socket, data) {
				socket.data.buffer += Buffer.from(data).toString("utf8");
				let newline = socket.data.buffer.indexOf("\n");
				while (newline >= 0) {
					const line = socket.data.buffer.slice(0, newline);
					socket.data.buffer = socket.data.buffer.slice(newline + 1);
					const frame = JSON.parse(line) as { type: string; id?: string };
					if (frame.type === "hello")
						socket.write(`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`);
					else if (frame.type === "request")
						socket.write(
							`${JSON.stringify({
								v: "0.1",
								type: "response",
								id: frame.id,
								result: {
									profileVersion: "1.0",
									capabilities: [],
									pid: 123,
									startedAt: new Date().toISOString(),
									schemaVersion: 1,
									readiness: {
										ready,
										state: ready ? "ready" : "degraded",
										windowMs: 0,
										failureThreshold: 0,
										reason: null,
										failure: null,
									},
									sessions: { active: 0 },
								},
							})}\n`,
						);
					newline = socket.data.buffer.indexOf("\n");
				}
			},
		},
	});
	const spawnStatus = async () => {
		const child = Bun.spawn([process.execPath, cli, "--socket", socketPath, "status", "--ready"], {
			cwd,
			env,
			stdout: "pipe",
			stderr: "pipe",
		});
		const [stdout, stderr, code] = await Promise.all([
			new Response(child.stdout).text(),
			new Response(child.stderr).text(),
			child.exited,
		]);
		return { stdout, stderr, code };
	};
	try {
		const notReady = await spawnStatus();
		expect(notReady.code, notReady.stderr).toBe(1);
		expect(JSON.parse(notReady.stdout.trim())).toMatchObject({ readiness: { ready: false } });
		ready = true;
		const readyResult = await spawnStatus();
		expect(readyResult.code, readyResult.stderr).toBe(0);
		expect(JSON.parse(readyResult.stdout.trim())).toMatchObject({ readiness: { ready: true } });
	} finally {
		listener.stop(true);
	}
});

test("compose gateway healthcheck requires readiness", async () => {
	const compose = await readFile(join(import.meta.dir, "../../../compose.yaml"), "utf8");
	expect(compose).toContain('test: ["CMD", "gajaeway", "status", "--ready"]');
});

test("Docker image healthcheck requires readiness", async () => {
	const dockerfile = await readFile(join(import.meta.dir, "../../../Dockerfile"), "utf8");
	expect(dockerfile).toContain("CMD gajaeway status --ready > /dev/null 2>&1 || exit 1");
});

test("status fallback ignores a relative configured socket path instead of resolving it from caller cwd", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-relative-"));
	lease = await acquireLease(directory, "gateway");
	await writeFile(join(directory, "config.json"), JSON.stringify({ socketPath: "gateway.sock" }));
	const probe = await probeGatewayStatus(join(directory, "gateway.sock"), directory, 100);
	expect(probe.outcome).toBe("failed");
	await expect(
		readGatewayStatus(join(directory, "gateway.sock"), directory, {
			negotiationTimeoutMs: 50,
			requestTimeoutMs: 50,
			connectDeadlineMs: 50,
		}),
	).rejects.toThrow();
});

test("CLI healthcheck refuses a relative configured socket path", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-relative-"));
	const statePath = join(directory, "healthcheck.json");
	await writeFile(join(directory, "config.json"), JSON.stringify({ socketPath: "gateway.sock" }));
	const cli = join(import.meta.dir, "../src/main.ts");
	const cwd = join(import.meta.dir, "../../..");
	const env: Record<string, string | undefined> = {
		...process.env,
		GAJAEWAY_HOME: directory,
		GAJAEWAY_HEALTHCHECK_STATE: statePath,
	};
	delete env.GAJAEWAY_SOCKET_PATH;
	const child = Bun.spawn([process.execPath, cli, "healthcheck", "--json", "--timeout-ms", "50"], {
		cwd,
		env: env as Record<string, string>,
		stdout: "pipe",
		stderr: "pipe",
	});
	const [stdout, stderr, code] = await Promise.all([
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
		child.exited,
	]);
	expect(code).toBe(1);
	expect(stdout).toBe("");
	expect(stderr).toContain("healthcheck cannot verify the managed gateway socket");
	await expect(readFile(statePath, "utf8")).rejects.toThrow();
});

test("status probe still fails fast when no live lease owns the socket", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-none-"));
	const probe = await probeGatewayStatus(join(directory, "missing.sock"), directory, 50);
	expect(probe.outcome).toBe("failed");
	expect(probe.error).toBeDefined();
});

test("status fallback ignores a held home lease for a different unavailable socket", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-other-"));
	lease = await acquireLease(directory, "gateway");
	const otherSocket = join(directory, "other.sock");
	const probe = await probeGatewayStatus(otherSocket, directory, 100);
	expect(probe.outcome).toBe("failed");
	await expect(
		readGatewayStatus(otherSocket, directory, {
			negotiationTimeoutMs: 50,
			requestTimeoutMs: 50,
			connectDeadlineMs: 50,
		}),
	).rejects.toThrow();
});

test("status fallback honors a configured socket path only when it matches the requested socket", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-configured-"));
	lease = await acquireLease(directory, "gateway");
	const configuredSocket = join(directory, "custom.sock");
	await writeFile(join(directory, "config.json"), JSON.stringify({ socketPath: configuredSocket }));
	const status = await readGatewayStatus(configuredSocket, directory);
	expect(status.lifecycle).toBe("starting");
	const probe = await probeGatewayStatus(join(directory, "gateway.sock"), directory, 100);
	expect(probe.outcome).toBe("failed");
});

test("status fallback distinguishes stopping from booting and bounds a wedged stop", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-stopping-"));
	lease = await acquireLease(directory, "gateway");
	const socketPath = join(directory, "gateway.sock");
	await writeGatewayStoppingMarker(directory, { pid: process.pid, token: lease.token, sinceMs: Date.now() });

	const stopping = await readGatewayStatus(socketPath, directory);
	expect(stopping).toMatchObject({
		pid: process.pid,
		lifecycle: "stopping",
		readiness: { ready: false, state: "degraded" },
	});
	expect(stopping.readiness?.reason).toContain("gateway_stopping");
	const fresh = await probeGatewayStatus(socketPath, directory, 1_000);
	expect(fresh.outcome).toBe("healthy");
	expect(fresh.status?.lifecycle).toBe("stopping");

	await writeGatewayStoppingMarker(directory, {
		pid: process.pid,
		token: lease.token,
		sinceMs: Date.now() - GATEWAY_STOPPING_GRACE_MS - 1_000,
	});
	const expired = await probeGatewayStatus(socketPath, directory, 1_000);
	expect(expired.outcome).toBe("failed");
	expect(expired.error).toContain("gateway stopping probe timed out");
});

test("marker-less daemon drain is recognized from a prior serving observation and stays bounded", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-legacy-drain-"));
	lease = await acquireLease(directory, "gateway");
	const socketPath = join(directory, "gateway.sock");
	const owner = await readLeaseOwner(directory, "gateway");
	if (!owner) throw new Error("missing lease owner");
	await writeGatewayServingMarker(directory, {
		pid: owner.pid,
		token: owner.token,
		startedAt: owner.startedAt,
		observedAtMs: Date.now() - GATEWAY_STOPPING_GRACE_MS - 1_000,
	});
	await writeFile(
		homeLayout(directory).lease("gateway"),
		`${JSON.stringify({
			...owner,
			startedAt: new Date(Date.now() - GATEWAY_STARTING_GRACE_MS - 1_000).toISOString(),
		})}\n`,
	);

	const draining = await probeGatewayStatus(socketPath, directory, 1_000);
	expect(draining.outcome).toBe("healthy");
	expect(draining.status?.lifecycle).toBe("stopping");
	const marked = await readGatewayServingMarker(directory);
	expect(marked?.drainingSinceMs).toBeDefined();
	if (!marked?.drainingSinceMs) throw new Error("missing drain observation");
	await writeGatewayServingMarker(directory, {
		...marked,
		drainingSinceMs: Date.now() - GATEWAY_STOPPING_GRACE_MS - 1_000,
	});
	const expired = await probeGatewayStatus(socketPath, directory, 1_000);
	expect(expired.outcome).toBe("failed");
	expect(expired.error).toContain("gateway stopping probe timed out");

	await writeGatewayServingMarker(directory, {
		...marked,
		token: "different-lease",
		drainingSinceMs: undefined,
	});
	const stalled = await probeGatewayStatus(socketPath, directory, 1_000);
	expect(stalled.outcome).toBe("failed");
	expect(stalled.error).toContain("gateway starting probe timed out");
});

/**
 * Root and processes with Linux CAP_DAC_OVERRIDE bypass `chmod 000` socket
 * permissions, so a permission-denial probe in this process would connect and
 * time out instead of observing EACCES/EPERM.
 */
function canBypassSocketPermissions(): boolean {
	if (process.getuid?.() === 0) return true;
	if (process.platform !== "linux") return false;
	try {
		const status = readFileSync("/proc/self/status", "utf8");
		const effective = /^CapEff:\s*([0-9a-fA-F]+)$/m.exec(status);
		if (effective === null) return false;
		// CAP_DAC_OVERRIDE (bit 1) bypasses file read/write permission checks.
		return (BigInt(`0x${effective[1]}`) & (1n << 1n)) !== 0n;
	} catch {
		return false;
	}
}

const bypassesSocketPermissions = canBypassSocketPermissions();

function resolveSetpriv(): string {
	for (const directory of (process.env.PATH ?? "").split(":")) {
		if (!directory) continue;
		const candidate = join(directory, "setpriv");
		if (existsSync(candidate)) return candidate;
	}
	for (const candidate of ["/usr/bin/setpriv", "/bin/setpriv"]) {
		if (existsSync(candidate)) return candidate;
	}
	throw new Error("privileged runner cannot drop CAP_DAC_OVERRIDE: setpriv not found");
}

/**
 * On a runner that bypasses socket file permissions, run the child with
 * CAP_DAC_OVERRIDE removed (still as the same user) so a `chmod 000` socket
 * connect produces the real EACCES/EPERM instead of succeeding.
 */
function withDroppedDacOverride(command: readonly string[]): string[] {
	if (!bypassesSocketPermissions) return [...command];
	if (process.platform !== "linux")
		throw new Error(`privileged runner on ${process.platform} cannot drop socket permission bypass`);
	return [resolveSetpriv(), "--bounding-set=-dac_override", "--inh-caps=-all", "--ambient-caps=-all", "--", ...command];
}

async function probePermissionDeniedInDroppedProcess(
	socketPath: string,
	home: string,
): Promise<{
	readonly readError: string | null;
	readonly probe: { readonly outcome: string; readonly error?: string };
}> {
	const moduleUrl = pathToFileURL(join(import.meta.dir, "../src/gateway-status.ts")).href;
	const script = `
import { readGatewayStatus, probeGatewayStatus } from ${JSON.stringify(moduleUrl)};
const socketPath = ${JSON.stringify(socketPath)};
const home = ${JSON.stringify(home)};
let readError = null;
try {
	await readGatewayStatus(socketPath, home);
} catch (error) {
	readError = error instanceof Error ? error.message : String(error);
}
const probe = await probeGatewayStatus(socketPath, home, 100);
console.log(JSON.stringify({ readError, probe }));
`;
	const child = Bun.spawn(withDroppedDacOverride([process.execPath, "-e", script]), {
		cwd: join(import.meta.dir, "../../.."),
		env: process.env,
		stdout: "pipe",
		stderr: "pipe",
	});
	const [stdout, stderr, code] = await Promise.all([
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
		child.exited,
	]);
	expect(code, stderr).toBe(0);
	return JSON.parse(stdout.trim()) as {
		readonly readError: string | null;
		readonly probe: { readonly outcome: string; readonly error?: string };
	};
}

test("status probe reports a socket permission error instead of inferring stopping", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-permission-"));
	lease = await acquireLease(directory, "gateway");
	const owner = await readLeaseOwner(directory, "gateway");
	if (!owner) throw new Error("missing lease owner");
	const socketPath = join(directory, "gateway.sock");
	const listener = Bun.listen({
		unix: socketPath,
		socket: {
			open() {},
			data() {},
		},
	});
	try {
		await writeGatewayServingMarker(directory, {
			pid: owner.pid,
			token: owner.token,
			startedAt: owner.startedAt,
			observedAtMs: Date.now(),
		});
		await chmod(socketPath, 0o000);
		if (bypassesSocketPermissions) {
			const result = await probePermissionDeniedInDroppedProcess(socketPath, directory);
			expect(result.readError).toMatch(/gateway socket connect permission denied/);
			expect(result.probe.outcome).toBe("inconclusive");
			expect(result.probe.error).toMatch(/permission denied.*(?:EACCES|EPERM)|(?:EACCES|EPERM)/);
		} else {
			await expect(readGatewayStatus(socketPath, directory)).rejects.toThrow(
				/gateway socket connect permission denied/,
			);
			const probe = await probeGatewayStatus(socketPath, directory, 100);
			expect(probe.outcome).toBe("inconclusive");
			expect(probe.error).toMatch(/permission denied.*(?:EACCES|EPERM)|(?:EACCES|EPERM)/);
		}
	} finally {
		await chmod(socketPath, 0o600).catch(() => {});
		listener.stop(true);
	}
});

test.skipIf(process.platform !== "linux")(
	"status probe rejects seccomp-denied connect and socket instead of inferring stopping",
	async () => {
		directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-seccomp-"));
		lease = await acquireLease(directory, "gateway");
		const owner = await readLeaseOwner(directory, "gateway");
		if (!owner) throw new Error("missing lease owner");
		const socketPath = join(directory, "gateway.sock");
		const fixture = join(import.meta.dir, "fixtures/seccomp-socket-probe.ts");
		const cwd = join(import.meta.dir, "../../..");
		const listener = Bun.listen({
			unix: socketPath,
			socket: {
				open() {},
				data() {},
			},
		});
		try {
			await writeGatewayServingMarker(directory, {
				pid: owner.pid,
				token: owner.token,
				startedAt: owner.startedAt,
				observedAtMs: Date.now(),
			});
			for (const mode of ["connect", "socket"] as const) {
				for (const errnoName of ["EPERM", "EACCES"] as const) {
					const resultPath = join(directory, `seccomp-${mode}-${errnoName}.json`);
					const child = Bun.spawn([process.execPath, fixture, mode, errnoName, socketPath, resultPath], {
						cwd,
						env: { ...process.env, GAJAEWAY_HOME: directory },
						stdout: "pipe",
						stderr: "pipe",
					});
					const [stdout, stderr, code] = await Promise.all([
						new Response(child.stdout).text(),
						new Response(child.stderr).text(),
						child.exited,
					]);
					const denial = `gateway socket connect permission denied (${errnoName})`;
					expect(code, stderr.trim()).toBe(1);
					expect(stdout).toBe("");
					expect(stderr).toContain(denial);
					const result = JSON.parse(await readFile(resultPath, "utf8")) as {
						mode: string;
						errnoName: string;
						readError: string | null;
						readLifecycle: string | null;
						accepts: boolean | null;
						acceptsError: string | null;
						probe: { outcome: string; error: string | null; lifecycle: string | null };
					};
					expect(result.mode).toBe(mode);
					expect(result.errnoName).toBe(errnoName);
					expect(result.readError).toContain(denial);
					expect(result.readLifecycle).toBeNull();
					expect(result.probe.outcome).toBe("inconclusive");
					expect(result.probe.error).toContain(denial);
					expect(result.accepts).toBeNull();
					expect(result.acceptsError).toContain(denial);
					const marker = await readGatewayServingMarker(directory);
					expect(marker?.token).toBe(owner.token);
					expect(marker?.drainingSinceMs).toBeUndefined();
				}
			}
		} finally {
			listener.stop(true);
		}
	},
);

test.skipIf(process.platform !== "linux")(
	"full listener backlog returns EAGAIN promptly without blocking the probe or healthcheck",
	async () => {
		directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-backlog-"));
		const socketPath = join(directory, "gateway.sock");
		const readyPath = join(directory, "listener.ready");
		const resultPath = join(directory, "probe.json");
		const statePath = join(directory, "healthcheck.json");
		await writeFile(
			statePath,
			JSON.stringify({ consecutiveFailures: HEALTHCHECK_FAILURE_THRESHOLD - 1, restartTimes: [], lastSuccessAt: null }),
		);
		const cwd = join(import.meta.dir, "../../..");
		const fixtureDir = join(import.meta.dir, "fixtures");
		const listener = Bun.spawn(
			[process.execPath, join(fixtureDir, "full-backlog-listener.ts"), socketPath, readyPath],
			{
				cwd,
				stdout: "pipe",
				stderr: "pipe",
			},
		);
		try {
			const readyDeadline = Date.now() + 5_000;
			while (!existsSync(readyPath)) {
				if (listener.exitCode !== null) {
					throw new Error(`listener exited early: ${await new Response(listener.stderr).text()}`);
				}
				if (Date.now() > readyDeadline) throw new Error("listener backlog did not become ready");
				await Bun.sleep(20);
			}
			const probeChild = Bun.spawn(
				[
					process.execPath,
					join(fixtureDir, "full-backlog-probe.ts"),
					socketPath,
					directory,
					"250",
					resultPath,
					statePath,
				],
				{
					cwd,
					env: { ...process.env, GAJAEWAY_HOME: directory },
					stdout: "pipe",
					stderr: "pipe",
				},
			);
			let killedByDeadline = false;
			const deadline = setTimeout(() => {
				killedByDeadline = true;
				probeChild.kill("SIGKILL");
			}, 3_000);
			const [stdout, stderr, code] = await Promise.all([
				new Response(probeChild.stdout).text(),
				new Response(probeChild.stderr).text(),
				probeChild.exited,
			]);
			clearTimeout(deadline);
			expect(killedByDeadline, `probe child hung: stdout=${stdout} stderr=${stderr}`).toBe(false);
			expect(code, stderr).toBe(0);
			const result = JSON.parse(await readFile(resultPath, "utf8")) as {
				native: { connected: boolean; errno: number; code?: string };
				nativeMs: number;
				probe: { outcome: string; error?: string; status?: unknown };
				probeMs: number;
				healthcheck: { decisionAction: string; restarts: number } | null;
			};
			expect(result.native).toEqual({ connected: false, errno: 11, code: "EAGAIN" });
			expect(result.probe.outcome).toBe("failed");
			expect(result.probe.status).toBeUndefined();
			expect(result.probe.error ?? "").not.toMatch(/permission denied|EPERM|EACCES/);
			expect(result.healthcheck).toEqual({ decisionAction: "restart", restarts: 1 });
			expect(result.nativeMs).toBeLessThan(500);
			expect(result.probeMs).toBeLessThan(1_500);
		} finally {
			listener.kill("SIGKILL");
			await listener.exited;
		}
	},
);

test("CLI status exits with a permission error when gateway.sock connect is denied", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-status-permission-e2e-"));
	lease = await acquireLease(directory, "gateway");
	const socketPath = join(directory, "gateway.sock");
	const cli = join(import.meta.dir, "../src/main.ts");
	const cwd = join(import.meta.dir, "../../..");
	const env = { ...process.env, GAJAEWAY_HOME: directory };
	const listener = Bun.listen({
		unix: socketPath,
		socket: {
			open() {},
			data() {},
		},
	});
	try {
		await chmod(socketPath, 0o000);
		const status = Bun.spawn(withDroppedDacOverride([process.execPath, cli, "--socket", socketPath, "status"]), {
			cwd,
			env,
			stdout: "pipe",
			stderr: "pipe",
		});
		const [stdout, stderr, code] = await Promise.all([
			new Response(status.stdout).text(),
			new Response(status.stderr).text(),
			status.exited,
		]);
		expect(code, stderr).toBe(1);
		expect(stdout).toBe("");
		expect(stderr).toContain("gateway socket connect permission denied");
		expect(stderr).toMatch(/EACCES|EPERM/);
	} finally {
		await chmod(socketPath, 0o600).catch(() => {});
		listener.stop(true);
	}
});

test("healthcheck restarts on the second consecutive failure, then applies cooldown and circuit breaker", () => {
	const [firstBackoff, secondBackoff] = HEALTHCHECK_RESTART_BACKOFF_MS;
	let state = emptyState;
	const now = Date.parse("2026-12-17T00:00:00.000Z");

	const first = decideHealthcheck(state, false, now);
	expect(first.action).toBe("wait");
	state = first.state;
	const second = decideHealthcheck(state, false, now + 1000);
	expect(second.action).toBe("restart");
	if (second.action !== "restart") throw new Error("unreachable");
	expect(second.restartIndex).toBe(1);
	state = second.state;
	expect(state.restartTimes).toEqual([now + 1000]);

	const flaky = decideHealthcheck(state, true, now + 2000);
	expect(flaky.action).toBe("healthy");
	expect(flaky.state.consecutiveFailures).toBe(0);
	state = flaky.state;

	// Failures during the post-restart cooldown do not kill the process again.
	state = decideHealthcheck(state, false, now + 3000).state;
	const backoff = decideHealthcheck(state, false, now + 4000);
	expect(backoff.action).toBe("suppress_backoff");
	if (backoff.action !== "suppress_backoff") throw new Error("unreachable");
	expect(backoff.nextAllowedAtMs).toBe(now + 1000 + firstBackoff);

	// Once the cooldown passes, the already-met failure threshold permits one restart.
	const secondRestart = decideHealthcheck(state, false, now + 1000 + firstBackoff);
	expect(secondRestart.action).toBe("restart");
	if (secondRestart.action !== "restart") throw new Error("unreachable");
	expect(secondRestart.restartIndex).toBe(2);
	state = secondRestart.state;

	const secondRestartAt = now + 1000 + firstBackoff;
	state = decideHealthcheck(state, false, secondRestartAt + 179_000).state;
	const longCooldown = decideHealthcheck(state, false, secondRestartAt + 180_000);
	expect(longCooldown.action).toBe("suppress_backoff");
	state = longCooldown.state;

	const thirdRestart = decideHealthcheck(state, false, secondRestartAt + secondBackoff);
	expect(thirdRestart.action).toBe("restart");
	if (thirdRestart.action !== "restart") throw new Error("unreachable");
	expect(thirdRestart.restartIndex).toBe(HEALTHCHECK_MAX_RESTARTS_PER_WINDOW);
	state = thirdRestart.state;

	const thirdRestartAt = secondRestartAt + secondBackoff;
	state = decideHealthcheck(state, false, thirdRestartAt + 179_000).state;
	const circuit = decideHealthcheck(state, false, thirdRestartAt + 180_000);
	expect(circuit.action).toBe("suppress_circuit");
	if (circuit.action !== "suppress_circuit") throw new Error("unreachable");
	const oldest = state.restartTimes[0] ?? 0;
	expect(circuit.retryAtMs).toBe(oldest + HEALTHCHECK_RESTART_WINDOW_MS);
});

test("healthcheck preserves future-dated restarts across backward wall-clock jumps", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-clock-"));
	const statePath = join(directory, "healthcheck.json");
	const now = Date.parse("2026-12-17T00:00:00.000Z");
	// A backward wall-clock jump leaves persisted restarts in the future.
	const futureRestarts = [now + 30 * 60_000, now + 40 * 60_000, now + 50 * 60_000];
	await writeFile(
		statePath,
		JSON.stringify({
			consecutiveFailures: HEALTHCHECK_FAILURE_THRESHOLD - 1,
			restartTimes: futureRestarts,
			lastSuccessAt: null,
		}),
	);
	let restarts = 0;
	const result = await runHealthcheck({
		statePath,
		probe: async () => ({ outcome: "failed" }),
		restart: () => {
			restarts++;
		},
		now: () => now,
		log: () => {},
	});
	expect(result.decision.action).toBe("suppress_circuit");
	if (result.decision.action !== "suppress_circuit") throw new Error("unreachable");
	expect(restarts).toBe(0);
	expect(result.decision.state.restartTimes).toEqual(futureRestarts);
	expect(result.decision.retryAtMs).toBe(futureRestarts[0] + HEALTHCHECK_RESTART_WINDOW_MS);
	expect((await loadState(statePath)).restartTimes).toEqual(futureRestarts);
});

test("healthcheck preserves restart budget across forward wall-clock jumps", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-forward-clock-"));
	const statePath = join(directory, "healthcheck.json");
	const start = Date.parse("2026-12-17T00:00:00.000Z");
	const recentRestarts = [start - 30 * 60_000, start - 20 * 60_000, start - 10 * 60_000];
	await writeFile(
		statePath,
		JSON.stringify({
			consecutiveFailures: HEALTHCHECK_FAILURE_THRESHOLD - 1,
			restartTimes: recentRestarts,
			lastSuccessAt: start - 40 * 60_000,
			observedAtMs: start - 5 * 60_000,
			observedUptimeMs: 1_000,
		}),
	);
	let restarts = 0;
	// The wall clock jumps forward two hours while monotonic uptime advances 30s.
	const now = start + 2 * 60 * 60_000;
	const result = await runHealthcheck({
		statePath,
		probe: async () => ({ outcome: "failed" }),
		restart: () => {
			restarts++;
		},
		now: () => now,
		monotonicNow: () => 31_000,
		log: () => {},
	});
	expect(result.decision.action).toBe("suppress_circuit");
	if (result.decision.action !== "suppress_circuit") throw new Error("unreachable");
	expect(restarts).toBe(0);
	const expectedRestarts = recentRestarts.map((at) => at + (now - (start - 5 * 60_000) - 30_000));
	expect(result.decision.state.restartTimes).toEqual(expectedRestarts);
	expect(result.decision.retryAtMs).toBe(expectedRestarts[0] + HEALTHCHECK_RESTART_WINDOW_MS);
	expect((await loadState(statePath)).restartTimes).toEqual(expectedRestarts);
});

test("overlapping healthchecks serialize so concurrent invocations cannot exceed the restart cap", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-overlap-"));
	const statePath = join(directory, "healthcheck.json");
	await writeFile(
		statePath,
		JSON.stringify({ consecutiveFailures: HEALTHCHECK_FAILURE_THRESHOLD - 1, restartTimes: [], lastSuccessAt: null }),
	);
	const now = Date.parse("2026-12-17T00:00:00.000Z");
	let restarts = 0;
	const runOnce = () =>
		runHealthcheck({
			statePath,
			probe: async () => ({ outcome: "failed" }),
			restart: async () => {
				restarts++;
				await Bun.sleep(50);
			},
			timeoutMs: 1_000,
			now: () => now,
			log: () => {},
		});

	const results = await Promise.all([runOnce(), runOnce()]);
	expect(restarts).toBe(1);
	expect(results.filter((result) => result.decision.action === "restart")).toHaveLength(1);
	expect(results.filter((result) => result.decision.action === "wait")).toHaveLength(1);
	expect((await loadState(statePath)).restartTimes).toHaveLength(1);
});

test("overlapping healthcheck processes serialize through the state lock", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-proc-"));
	const statePath = join(directory, "healthcheck.json");
	const restartLog = join(directory, "restarts.log");
	await writeFile(
		statePath,
		JSON.stringify({ consecutiveFailures: HEALTHCHECK_FAILURE_THRESHOLD - 1, restartTimes: [], lastSuccessAt: null }),
	);
	const fixture = join(import.meta.dir, "fixtures", "healthcheck-race.ts");
	const spawn = () =>
		Bun.spawn([process.execPath, fixture, statePath, restartLog], {
			stdout: "pipe",
			stderr: "pipe",
		});
	const children = [spawn(), spawn()];
	const results = await Promise.all(
		children.map(async (child) => ({ code: await child.exited, stderr: await new Response(child.stderr).text() })),
	);
	for (const result of results) expect(result.code, result.stderr).toBe(0);
	const restarts = (await readFile(restartLog, "utf8")).trim().split("\n").filter(Boolean);
	expect(restarts).toHaveLength(1);
	expect((await loadState(statePath)).restartTimes).toHaveLength(1);
});

test("runHealthcheck persists failures and bounds restarts even when the restart command fails", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-"));
	const statePath = join(directory, "healthcheck.json");
	let now = Date.parse("2026-12-17T00:00:00.000Z");
	let restartCalls = 0;
	const failingRestart = async () => {
		restartCalls++;
		throw new Error("systemctl unavailable");
	};
	const runOnce = () =>
		runHealthcheck({
			statePath,
			probe: async () => ({ outcome: "failed" }),
			restart: failingRestart,
			timeoutMs: 20_000,
			now: () => now,
			log: () => {},
		});

	const first = await runOnce();
	expect(first.decision.action).toBe("wait");
	expect(first.restarted).toBe(false);
	expect((await loadState(statePath)).consecutiveFailures).toBe(1);

	now += 2 * 60_000;
	await expect(runOnce()).rejects.toThrow("systemctl unavailable");
	expect(restartCalls).toBe(1);
	// The attempt is persisted before the restart command runs, so a broken or
	// hanging restart cannot turn the timer into an unbounded restart loop.
	const afterFailure = await loadState(statePath);
	expect(afterFailure.consecutiveFailures).toBe(0);
	expect(afterFailure.restartTimes).toHaveLength(1);

	now += 60_000;
	const cooled = await runOnce();
	expect(cooled.decision.action).toBe("wait");
	now += 1_000;
	const suppressed = await runOnce();
	expect(suppressed.decision.action).toBe("suppress_backoff");
	expect(restartCalls).toBe(1);
});

test("runHealthcheck dry-run neither writes state nor calls restart", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-dry-"));
	const statePath = join(directory, "healthcheck.json");
	await writeFile(
		statePath,
		JSON.stringify({ consecutiveFailures: HEALTHCHECK_FAILURE_THRESHOLD - 1, restartTimes: [], lastSuccessAt: null }),
	);
	let restarts = 0;
	const result = await runHealthcheck({
		statePath,
		probe: async () => ({ outcome: "failed" }),
		restart: () => {
			restarts++;
		},
		dryRun: true,
		log: () => {},
	});
	expect(result.decision.action).toBe("restart");
	expect(result.restarted).toBe(false);
	expect(restarts).toBe(0);
	expect(JSON.parse(await readFile(statePath, "utf8")).consecutiveFailures).toBe(HEALTHCHECK_FAILURE_THRESHOLD - 1);
});

test("corrupt healthcheck state refuses restarts instead of resetting the circuit", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-corrupt-"));
	const statePath = join(directory, "healthcheck.json");
	const now = Date.parse("2026-12-17T00:00:00.000Z");
	const corrupted = JSON.stringify({
		consecutiveFailures: 0,
		restartTimes: [now - 30_000, now - 20_000, now - 10_000],
		lastSuccessAt: now - 40_000,
	}).slice(0, 40);
	await writeFile(statePath, corrupted, "utf8");
	expect(await loadHealthcheckState(statePath)).toMatchObject({ kind: "invalid" });

	let restarts = 0;
	for (let attempt = 0; attempt < 2; attempt++) {
		const result = await runHealthcheck({
			statePath,
			probe: async () => ({ outcome: "failed" }),
			restart: () => {
				restarts++;
			},
			now: () => now + attempt * 1_000,
			log: () => {},
		});
		expect(result.decision.action).toBe("suppress_invalid_state");
		expect(result.restarted).toBe(false);
	}
	expect(restarts).toBe(0);
	expect(await readFile(statePath, "utf8")).toBe(corrupted);

	await rm(statePath);
	await mkdir(statePath);
	expect(await loadHealthcheckState(statePath)).toMatchObject({ kind: "invalid" });
	const unreadable = await runHealthcheck({
		statePath,
		probe: async () => ({ outcome: "failed" }),
		restart: () => {
			restarts++;
		},
		now: () => now + 5_000,
		log: () => {},
	});
	expect(unreadable.decision.action).toBe("suppress_invalid_state");
	expect(unreadable.restarted).toBe(false);
	expect(restarts).toBe(0);
});

test("runHealthcheck treats permission-denied probes as inconclusive without changing state or restarting", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-inconclusive-"));
	const statePath = join(directory, "healthcheck.json");
	const logs: string[] = [];
	let restarts = 0;
	const probe = async () => ({
		outcome: "inconclusive" as const,
		reason: "gateway socket connect permission denied (EPERM) at /tmp/gateway.sock",
	});
	const run = (dryRun = false) =>
		runHealthcheck({
			statePath,
			probe,
			restart: () => {
				restarts++;
			},
			...(dryRun ? { dryRun } : {}),
			log: (line) => logs.push(line),
		});

	const first = await run();
	expect(first.decision.action).toBe("inconclusive");
	expect(first.restarted).toBe(false);
	expect(first.message).toContain("permission denied");
	expect(logs.join("\n")).toContain("permission denied");
	expect(restarts).toBe(0);
	await expect(readFile(statePath, "utf8")).rejects.toThrow();

	const second = await run();
	expect(second.decision.action).toBe("inconclusive");
	expect(restarts).toBe(0);
	await expect(readFile(statePath, "utf8")).rejects.toThrow();

	const now = Date.parse("2026-12-17T00:00:00.000Z");
	const seeded = {
		consecutiveFailures: 1,
		restartTimes: [now - HEALTHCHECK_RESTART_WINDOW_MS - 10_000],
		lastSuccessAt: now - 600_000,
		observedAtMs: now - 30_000,
		observedUptimeMs: 1_000,
	};
	const seededRaw = JSON.stringify(seeded, null, 2);
	await writeFile(statePath, seededRaw);
	logs.length = 0;

	const third = await run();
	const fourth = await run();
	expect(third.decision.action).toBe("inconclusive");
	expect(fourth.decision.action).toBe("inconclusive");
	expect(restarts).toBe(0);
	expect(await readFile(statePath, "utf8")).toBe(seededRaw);
	expect(logs.join("\n")).toContain("permission denied");

	logs.length = 0;
	const dry = await run(true);
	expect(dry.decision.action).toBe("inconclusive");
	expect(dry.restarted).toBe(false);
	expect(logs.some((line) => line.startsWith("dry-run:") && line.includes("permission denied"))).toBe(true);
	expect(restarts).toBe(0);
	expect(await readFile(statePath, "utf8")).toBe(seededRaw);
});

test("a genuine failure after inconclusive probes still reaches the restart threshold", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-after-inconclusive-"));
	const statePath = join(directory, "healthcheck.json");
	const now = Date.parse("2026-12-17T00:00:00.000Z");
	await writeFile(statePath, JSON.stringify({ consecutiveFailures: 1, restartTimes: [], lastSuccessAt: null }));
	let restarts = 0;
	const inconclusive = await runHealthcheck({
		statePath,
		probe: async () => ({ outcome: "inconclusive", reason: "gateway socket connect permission denied (EPERM)" }),
		restart: () => {
			restarts++;
		},
		now: () => now,
		log: () => {},
	});
	expect(inconclusive.decision.action).toBe("inconclusive");
	expect(restarts).toBe(0);
	expect((await loadState(statePath)).consecutiveFailures).toBe(1);

	const genuine = await runHealthcheck({
		statePath,
		probe: async () => ({ outcome: "failed" }),
		restart: () => {
			restarts++;
		},
		now: () => now + 1_000,
		log: () => {},
	});
	expect(genuine.decision.action).toBe("restart");
	expect(genuine.restarted).toBe(true);
	expect(restarts).toBe(1);
	const after = await loadState(statePath);
	expect(after.consecutiveFailures).toBe(0);
	expect(after.restartTimes).toHaveLength(1);
});

test.skipIf(process.platform !== "linux")(
	"seccomp EPERM healthcheck is inconclusive and never restarts a healthy gateway",
	async () => {
		directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-seccomp-"));
		lease = await acquireLease(directory, "gateway");
		const owner = await readLeaseOwner(directory, "gateway");
		if (!owner) throw new Error("missing lease owner");
		const socketPath = join(directory, "gateway.sock");
		await writeFile(join(directory, "config.json"), JSON.stringify({ socketPath }));
		await writeGatewayServingMarker(directory, {
			pid: owner.pid,
			token: owner.token,
			startedAt: owner.startedAt,
			observedAtMs: Date.now(),
		});
		const statePath = join(directory, "healthcheck.json");
		const now = Date.parse("2026-12-17T00:00:00.000Z");
		const seeded = {
			consecutiveFailures: 1,
			restartTimes: [now - HEALTHCHECK_RESTART_WINDOW_MS - 10_000],
			lastSuccessAt: now - 600_000,
		};
		const seededRaw = JSON.stringify(seeded, null, 2);
		await writeFile(statePath, seededRaw);
		const fakeBin = join(directory, "bin");
		await mkdir(fakeBin);
		const restartLog = join(directory, "restarts.log");
		const systemctl = join(fakeBin, "systemctl");
		await writeFile(systemctl, '#!/bin/sh\nprintf \'%s\\n\' "$*" >> "$STUB_SYSTEMCTL_LOG"\nexit 0\n');
		await chmod(systemctl, 0o755);
		const fixture = join(import.meta.dir, "fixtures/seccomp-healthcheck.ts");
		const cwd = join(import.meta.dir, "../../..");
		const listener = Bun.listen({
			unix: socketPath,
			socket: {
				open() {},
				data() {},
			},
		});
		try {
			for (const mode of ["run", "dry-run"] as const) {
				const resultPath = join(directory, `healthcheck-${mode}.json`);
				const env: Record<string, string | undefined> = {
					...process.env,
					GAJAEWAY_HOME: directory,
					GAJAEWAY_HEALTHCHECK_STATE: statePath,
					XDG_STATE_HOME: join(directory, "state"),
					PATH: `${fakeBin}:${process.env.PATH ?? ""}`,
					STUB_SYSTEMCTL_LOG: restartLog,
				};
				delete env.GAJAEWAY_SOCKET_PATH;
				const child = Bun.spawn([process.execPath, fixture, mode, resultPath], {
					cwd,
					env: env as Record<string, string>,
					stdout: "pipe",
					stderr: "pipe",
				});
				const [stdout, stderr, code] = await Promise.all([
					new Response(child.stdout).text(),
					new Response(child.stderr).text(),
					child.exited,
				]);
				expect(code, stderr).toBe(75);
				expect(stdout).toContain("permission denied");
				expect(stdout).toContain("inconclusive");
				if (mode === "dry-run") expect(stdout).toContain("dry-run:");
				const result = JSON.parse(await readFile(resultPath, "utf8")) as { exitCode: number };
				expect(result.exitCode).toBe(75);
				expect(await readFile(statePath, "utf8")).toBe(seededRaw);
			}
			await expect(readFile(restartLog, "utf8")).rejects.toThrow();
		} finally {
			listener.stop(true);
		}
	},
);

test("Darwin gateway restart bootstraps an unloaded LaunchAgent after kickstart fails", async () => {
	const commands: Array<{ command: readonly string[]; silent?: boolean }> = [];
	await restartGatewayService({
		platform: "darwin",
		uid: 501,
		env: { HOME: "/Users/tester" },
		runner: async (command, options) => {
			commands.push({ command, ...(options?.silent === undefined ? {} : { silent: options.silent }) });
			if (command[1] === "kickstart") return 113;
			if (command[1] === "print") return 113;
			if (command[1] === "bootstrap") return 0;
			throw new Error(`unexpected command: ${command.join(" ")}`);
		},
	});
	expect(commands).toEqual([
		{ command: ["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.gateway"] },
		{ command: ["launchctl", "print", "gui/501/dev.gajaeway.gateway"], silent: true },
		{
			command: ["launchctl", "bootstrap", "gui/501", "/Users/tester/Library/LaunchAgents/dev.gajaeway.gateway.plist"],
		},
	]);
});

test("Darwin gateway restart keeps the kickstart failure when the LaunchAgent is already loaded", async () => {
	const commands: string[][] = [];
	await expect(
		restartGatewayService({
			platform: "darwin",
			uid: 501,
			launchAgentsDir: "/tmp/custom-agents",
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "kickstart") return 113;
				if (command[1] === "print") return 0;
				throw new Error(`unexpected command: ${command.join(" ")}`);
			},
		}),
	).rejects.toThrow("launchctl kickstart -k gui/501/dev.gajaeway.gateway exited with status 113");
	expect(commands).toHaveLength(2);
});

test("Darwin gateway restart uses the configured LaunchAgents directory for bootstrap", async () => {
	const commands: string[][] = [];
	await restartGatewayService({
		platform: "darwin",
		uid: 501,
		launchAgentsDir: "/tmp/custom-agents",
		runner: async (command) => {
			commands.push([...command]);
			if (command[1] === "kickstart") return 113;
			if (command[1] === "print") return 113;
			return 0;
		},
	});
	expect(commands.at(-1)).toEqual([
		"launchctl",
		"bootstrap",
		"gui/501",
		"/tmp/custom-agents/dev.gajaeway.gateway.plist",
	]);
});

test("CLI healthcheck probes the configured managed socket when no override is given", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-managed-"));
	const configuredSocket = join(directory, "custom.sock");
	await writeFile(join(directory, "config.json"), JSON.stringify({ socketPath: configuredSocket }));
	lease = await acquireLease(directory, "gateway");
	const statePath = join(directory, "healthcheck.json");
	const cli = join(import.meta.dir, "../src/main.ts");
	const cwd = join(import.meta.dir, "../../..");
	const env: Record<string, string | undefined> = {
		...process.env,
		GAJAEWAY_HOME: directory,
		GAJAEWAY_HEALTHCHECK_STATE: statePath,
	};
	delete env.GAJAEWAY_SOCKET_PATH;
	const child = Bun.spawn([process.execPath, cli, "healthcheck", "--dry-run", "--json", "--timeout-ms", "50"], {
		cwd,
		env: env as Record<string, string>,
		stdout: "pipe",
		stderr: "pipe",
	});
	const [stdout, stderr, code] = await Promise.all([
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
		child.exited,
	]);
	expect(code, stderr).toBe(0);
	expect(JSON.parse(stdout.trim())).toMatchObject({ decision: { action: "healthy" }, restarted: false });
	await expect(readFile(statePath, "utf8")).rejects.toThrow();
});

test("CLI healthcheck refuses an alternate socket override instead of restarting the managed service", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-cli-healthcheck-override-"));
	const cli = join(import.meta.dir, "../src/main.ts");
	const cwd = join(import.meta.dir, "../../..");
	const otherSocket = join(directory, "other.sock");
	const statePath = join(directory, "healthcheck.json");
	const baseEnv: Record<string, string | undefined> = {
		...process.env,
		GAJAEWAY_HOME: directory,
		GAJAEWAY_HEALTHCHECK_STATE: statePath,
	};
	delete baseEnv.GAJAEWAY_SOCKET_PATH;
	const env = baseEnv as Record<string, string>;

	const byFlag = Bun.spawn(
		[process.execPath, cli, "--socket", otherSocket, "healthcheck", "--json", "--timeout-ms", "50"],
		{ cwd, env, stdout: "pipe", stderr: "pipe" },
	);
	const [flagOut, flagErr, flagCode] = await Promise.all([
		new Response(byFlag.stdout).text(),
		new Response(byFlag.stderr).text(),
		byFlag.exited,
	]);
	expect(flagCode).toBe(1);
	expect(flagOut).toBe("");
	expect(flagErr).toContain("does not match managed gateway socket");
	await expect(readFile(statePath, "utf8")).rejects.toThrow();

	const byEnv = Bun.spawn([process.execPath, cli, "healthcheck", "--json", "--timeout-ms", "50"], {
		cwd,
		env: { ...env, GAJAEWAY_SOCKET_PATH: otherSocket },
		stdout: "pipe",
		stderr: "pipe",
	});
	const [envOut, envErr, envCode] = await Promise.all([
		new Response(byEnv.stdout).text(),
		new Response(byEnv.stderr).text(),
		byEnv.exited,
	]);
	expect(envCode).toBe(1);
	expect(envOut).toBe("");
	expect(envErr).toContain("does not match managed gateway socket");
	await expect(readFile(statePath, "utf8")).rejects.toThrow();
});
