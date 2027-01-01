import { constants, type Stats } from "node:fs";
import { access, lstat, mkdir, readFile, realpath } from "node:fs/promises";
import { homedir } from "node:os";
import { isAbsolute, join, resolve } from "node:path";
import { acquireLease, homeLayout, installUpStopEndpoint, type Lease, LeaseHeldError } from "@gajae-gateway/home";
import { type AgyProbeOutcome, isCliEngine, MIN_AGY_VERSION, verifyAgyExecutable } from "@gajae-gateway/protocol";
import { assertAgentDb, assertNoSharedRotatingOAuthCredentials } from "./broker-agent/agent-db";
import {
	BROKER_ENV_PROTECTED_KEYS,
	LIVE_BROKER_ENV_KEYS,
	resolveBrokerAgentDataSource,
	resolveBrokerAgentSource,
} from "./broker-agent/allowlist";
import { assertAgentDirectory, BrokerAgentError, recoverProvision } from "./broker-agent/provision";
import { watchBrokerLiveness } from "./broker-watchdog";
import type { GatewayConfig } from "./config";
import { parseAgyServerStatus } from "./orchestrator/agy-client";
import { GJC_ATTACH_ONLY_ENV, readPinnedGjcVersion } from "./orchestrator/broker";
import { resolveCliExecutable } from "./orchestrator/cli-client";

const BROKER_ENV_FILE = "broker.env";

export async function runBrokerHost(config: GatewayConfig): Promise<number> {
	let lease: Lease;
	try {
		lease = await acquireLease(config.home, "broker");
		console.info(`lease_acquired name=broker pid=${process.pid}`);
	} catch (error) {
		if (error instanceof LeaseHeldError) console.error(error.message);
		else {
			console.error(`lease_failed name=broker detail=${error instanceof Error ? error.message : String(error)}`);
			console.error(`broker_host_refused ${error instanceof Error ? error.message : String(error)}`);
		}
		return 1;
	}
	let stopControl: ForegroundBrokerStopControl | undefined;
	try {
		// Install before any executable probe or broker spawn so the stop env is
		// consumed and removed before child processes can inherit it.
		stopControl = await installBrokerStopControl();
		if (config.engine === "agy") {
			return await runAgyBrokerHost(config, stopControl);
		}
		if (isCliEngine(config.engine)) {
			console.error(`broker host is not used with the ${config.engine} engine`);
			return 1;
		}
		const layout = homeLayout(config.home);
		const agentDir = resolve(config.gjc.agentDir);
		await assertAgentDirectory(agentDir);
		const agentReal = await realpath(agentDir);
		const operatorAgent = resolveBrokerAgentSource();
		const operatorReal = await realpath(operatorAgent).catch(() => resolve(operatorAgent));
		if (agentReal === operatorReal)
			throw new BrokerAgentError("broker_agent_live_link", "agentDir is the operator agent directory");

		await recoverProvision(config.home, agentDir, lease);
		const manifest = await readProvisionManifest(layout.brokerProvisionManifest);
		if (!manifest) throw new BrokerAgentError("broker_agent_unprovisioned", "manifest is absent or invalid");
		if (manifest.version !== 3)
			throw new BrokerAgentError(
				"broker_agent_unprovisioned",
				`legacy broker manifest version ${String(manifest.version)} requires filtered re-provisioning`,
			);
		if (manifest.agentDir !== agentReal)
			throw new BrokerAgentError("broker_agent_unrecoverable", "manifest agentDir does not match config");
		await validateTargetAgentDb(agentDir, manifest);

		const brokerEnv = await readBrokerEnvironment(join(config.home, BROKER_ENV_FILE));
		for (const key of LIVE_BROKER_ENV_KEYS) {
			if (process.env[key] !== undefined || brokerEnv[key] !== undefined)
				throw new BrokerAgentError("broker_agent_live_link", `refused ${key}`);
		}
		for (const key of BROKER_ENV_PROTECTED_KEYS.slice(LIVE_BROKER_ENV_KEYS.length)) {
			if (brokerEnv[key] !== undefined)
				throw new BrokerAgentError("broker_agent_live_link", `broker.env may not set ${key}`);
		}

		const exe = await realpath(layout.gjcExecutable());
		await access(exe, constants.X_OK);
		const env: NodeJS.ProcessEnv = {
			HOME: process.env.HOME ?? homedir(),
			PATH: process.env.PATH ?? "",
			LANG: process.env.LANG ?? "C",
			GJC_CODING_AGENT_DIR: agentDir,
			[GJC_ATTACH_ONLY_ENV]: "0",
			...brokerEnv,
			// Sessions run `gajaeway` from their shells; without this they resolve the default home.
			GAJAEWAY_HOME: resolve(config.home),
		};
		const version = await versionOf(exe, env, config.home, parseGjcVersion);
		// The release beside the running binary owns the pin (see pinnedGjcCandidatePaths), so
		// the host and `gajaeway services install` resolve the same version for this install.
		const pinned = readPinnedGjcVersion();
		if (version !== pinned)
			throw new Error(`broker_host_version_mismatch running=${version ?? "unknown"} required=${pinned}`);
		return await runForegroundBroker(exe, agentDir, env, config.home, { stopControl });
	} catch (error) {
		console.error(`broker_host_refused ${error instanceof Error ? error.message : String(error)}`);
		return 1;
	} finally {
		await stopControl?.close();
		await lease.release();
	}
}

async function readProvisionManifest(path: string): Promise<Record<string, unknown> | undefined> {
	try {
		const info = await lstat(path);
		if (info.isSymbolicLink() || !info.isFile() || info.nlink !== 1 || (info.mode & 0o777) !== 0o600) return undefined;
		const value: unknown = JSON.parse(await readFile(path, "utf8"));
		if (!value || typeof value !== "object" || Array.isArray(value)) return undefined;
		const record = value as Record<string, unknown>;
		if (
			(record.version !== 2 && record.version !== 3) ||
			typeof record.genId !== "string" ||
			!record.entries ||
			typeof record.entries !== "object"
		)
			return undefined;
		return record;
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
		throw error;
	}
}

async function validateTargetAgentDb(agentDir: string, manifest: Record<string, unknown>): Promise<void> {
	const path = join(agentDir, "agent.db");
	const info = await lstat(path).catch(() => undefined);
	if (!info || info.isSymbolicLink() || !info.isFile() || info.nlink !== 1 || (info.mode & 0o777) !== 0o600)
		throw new BrokerAgentError("broker_agent_unrecoverable", "agent.db must be a regular 0600 file with one link");
	await assertAgentDb(path);
	const sourceDbPath = join(provisionSourceRoot(manifest), "agent.db");
	const sourceInfo = await lstat(sourceDbPath).catch(() => undefined);
	if (sourceInfo?.isFile() && !sourceInfo.isSymbolicLink()) assertNoSharedRotatingOAuthCredentials(path, sourceDbPath);
}

function provisionSourceRoot(manifest: Record<string, unknown>): string {
	if (typeof manifest.dataSource === "string" && isAbsolute(manifest.dataSource)) return resolve(manifest.dataSource);
	if (typeof manifest.source === "string" && isAbsolute(manifest.source))
		return resolveBrokerAgentDataSource(manifest.source);
	return resolveBrokerAgentSource();
}

async function readBrokerEnvironment(path: string): Promise<Record<string, string>> {
	let info: Stats;
	try {
		info = await lstat(path);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return {};
		throw new BrokerAgentError(
			"broker_agent_live_link",
			`broker.env unavailable: ${(error as NodeJS.ErrnoException).code ?? "unknown"}`,
		);
	}
	if (info.isSymbolicLink() || !info.isFile() || info.nlink !== 1 || (info.mode & 0o777) !== 0o600)
		throw new BrokerAgentError(
			"broker_agent_live_link",
			"broker.env must be a regular file with mode 0600 and one link",
		);
	const result: Record<string, string> = {};
	for (const [index, raw] of (await readFile(path, "utf8")).split(/\r?\n/).entries()) {
		const line = raw.trim();
		if (!line || line.startsWith("#")) continue;
		const separator = line.indexOf("=");
		if (separator <= 0) throw new BrokerAgentError("broker_agent_live_link", `broker.env invalid line=${index + 1}`);
		const key = line.slice(0, separator).trim();
		if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key) || key in result)
			throw new BrokerAgentError("broker_agent_live_link", `broker.env invalid key line=${index + 1}`);
		result[key] = line.slice(separator + 1);
	}
	return result;
}

async function runAgyBrokerHost(
	config: GatewayConfig,
	stopControl: ForegroundBrokerStopControl | undefined,
): Promise<number> {
	const agyConfig = config.agy ?? { stateDir: homeLayout(config.home).cliStateDir("agy") };
	if (agyConfig.attachExternalServer === true || (agyConfig.serverMode ?? "attached") === "embedded") {
		throw new Error(
			`broker host is not used with agy serverMode=${agyConfig.serverMode ?? "attached"}${agyConfig.attachExternalServer === true ? " attachExternalServer=true" : ""}`,
		);
	}
	const stateDir = resolve(agyConfig.stateDir);
	await mkdir(stateDir, { recursive: true, mode: 0o700 });
	const exe = resolveCliExecutable("agy", agyConfig.executable);
	await access(exe, constants.X_OK);
	const env: NodeJS.ProcessEnv = {
		...process.env,
		HOME: process.env.HOME ?? homedir(),
		PATH: process.env.PATH ?? "",
		LANG: process.env.LANG ?? "C",
		GAJAEWAY_HOME: resolve(config.home),
	};
	const verification = await verifyAgyExecutable(
		(args, timeoutMs) => probeAgyExecutableCommand(exe, args, env, config.home, timeoutMs),
		{ timeoutMs: AGY_EXECUTABLE_PROBE_TIMEOUT_MS },
	);
	if (!verification.ok) {
		throw new Error(
			`broker_host_agy_version_mismatch running=${verification.version ?? "unknown"} required>=${MIN_AGY_VERSION} detail=${verification.error}`,
		);
	}
	const addDirArgs: string[] = [];
	const memoryDir = join(resolve(config.home), "memory");
	await mkdir(memoryDir, { recursive: true, mode: 0o700 });
	addDirArgs.push("--add-dir", memoryDir);
	for (const dir of agyConfig.addDirs ?? []) {
		addDirArgs.push("--add-dir", dir);
	}
	const agyArgs = [exe, ...addDirArgs, "server", "run"];
	return await runForegroundBroker(
		exe,
		stateDir,
		env,
		config.home,
		{
			watchdog: (childPid, signal) => watchAgyServerLiveness(exe, env, config.home, childPid, signal),
			stopControl,
		},
		agyArgs,
	);
}

/** Upper bound for one `agy --version`/`--help` executable check. */
export const AGY_EXECUTABLE_PROBE_TIMEOUT_MS = 5_000;
/** How long a timed-out executable probe gets to exit on SIGTERM before SIGKILL. */
const AGY_EXECUTABLE_PROBE_REAP_MS = 2_000;

async function probeAgyExecutableCommand(
	exe: string,
	args: readonly string[],
	env: NodeJS.ProcessEnv,
	cwd: string,
	timeoutMs: number,
): Promise<AgyProbeOutcome> {
	let child: Bun.Subprocess<"ignore", "pipe", "pipe">;
	try {
		child = Bun.spawn([exe, ...args], {
			cwd,
			env,
			stdin: "ignore",
			stdout: "pipe",
			stderr: "pipe",
		});
	} catch (error) {
		return { state: "error", detail: error instanceof Error ? error.message : String(error) };
	}
	const answered = Promise.all([
		child.exited.then(
			(exitCode) => exitCode,
			() => -1,
		),
		new Response(child.stdout).text().catch(() => ""),
		new Response(child.stderr).text().catch(() => ""),
	]).then(([exitCode, stdout, stderr]) => ({ exitCode, stdout, stderr }));
	let timer: ReturnType<typeof setTimeout> | undefined;
	const timedOut = new Promise<"timeout">((resolve) => {
		timer = setTimeout(() => resolve("timeout"), timeoutMs);
	});
	try {
		const outcome = await Promise.race([answered, timedOut]);
		if (outcome === "timeout") {
			await terminateStatusProbe(child, AGY_EXECUTABLE_PROBE_REAP_MS);
			return { state: "timeout" };
		}
		return { state: "answered", ...outcome };
	} finally {
		if (timer !== undefined) clearTimeout(timer);
	}
}

/** Upper bound for one `agy server status` probe; a wedged server must not stall the watchdog counter. */
export const AGY_STATUS_PROBE_TIMEOUT_MS = 15_000;
/** How long a timed-out or aborted status probe gets to exit on SIGTERM before SIGKILL. */
export const AGY_STATUS_PROBE_REAP_MS = 2_000;

/** Test seams; production uses the constants above. */
export type AgyServerLivenessOptions = {
	readonly intervalMs?: number;
	readonly startupGraceMs?: number;
	readonly maxConsecutiveFailures?: number;
	readonly probeTimeoutMs?: number;
	readonly probeReapMs?: number;
};

type AgyStatusProbe =
	| { readonly state: "answered"; readonly exitCode: number; readonly stdout: string; readonly stderr: string }
	| { readonly state: "timeout" }
	| { readonly state: "aborted" };

/**
 * Runs one `agy server status` probe under a hard deadline. A server that stops
 * answering cannot leave this promise pending: the deadline or an abort kills
 * and reaps the probe, handing control back to the failure counter.
 */
async function probeAgyServerStatus(
	exe: string,
	env: NodeJS.ProcessEnv,
	cwd: string,
	timeoutMs: number,
	reapMs: number,
	signal: AbortSignal,
): Promise<AgyStatusProbe> {
	const child = Bun.spawn([exe, "server", "status"], {
		cwd,
		env,
		stdin: "ignore",
		stdout: "pipe",
		stderr: "pipe",
	});
	const answered = Promise.all([
		child.exited.then(
			(exitCode) => exitCode,
			() => -1,
		),
		new Response(child.stdout).text().catch(() => ""),
		new Response(child.stderr).text().catch(() => ""),
	]).then(([exitCode, stdout, stderr]) => ({ exitCode, stdout, stderr }));
	let timer: ReturnType<typeof setTimeout> | undefined;
	let interrupt: (state: "timeout" | "aborted") => void = () => {};
	const interrupted = new Promise<"timeout" | "aborted">((resolve) => {
		interrupt = resolve;
		timer = setTimeout(() => resolve("timeout"), timeoutMs);
	});
	const onAbort = () => interrupt("aborted");
	if (signal.aborted) onAbort();
	else signal.addEventListener("abort", onAbort, { once: true });
	try {
		const outcome = await Promise.race([answered, interrupted]);
		if (typeof outcome === "string") {
			await terminateStatusProbe(child, reapMs);
			return { state: outcome };
		}
		return { state: "answered", ...outcome };
	} finally {
		if (timer !== undefined) clearTimeout(timer);
		signal.removeEventListener("abort", onAbort);
	}
}

async function terminateStatusProbe(child: Bun.Subprocess, reapMs: number): Promise<void> {
	const exited = child.exited.then(
		() => true,
		() => true,
	);
	for (const signal of ["SIGTERM", "SIGKILL"] as const) {
		try {
			child.kill(signal);
		} catch {
			// Already exited; the bounded wait below observes it.
		}
		if (await exitWithin(exited, reapMs)) return;
	}
	console.error(`agy_server_status_probe_reap_failed pid=${child.pid}`);
}

async function exitWithin(exited: Promise<boolean>, timeoutMs: number): Promise<boolean> {
	let timer: ReturnType<typeof setTimeout> | undefined;
	const deadline = new Promise<boolean>((resolve) => {
		timer = setTimeout(() => resolve(false), timeoutMs);
	});
	try {
		return await Promise.race([exited, deadline]);
	} finally {
		if (timer !== undefined) clearTimeout(timer);
	}
}

export async function watchAgyServerLiveness(
	exe: string,
	env: NodeJS.ProcessEnv,
	cwd: string,
	childPid: number,
	signal: AbortSignal,
	options: AgyServerLivenessOptions = {},
): Promise<string | undefined> {
	const startupGraceMs = options.startupGraceMs ?? 30_000;
	const intervalMs = options.intervalMs ?? 10_000;
	const maxConsecutiveFailures = options.maxConsecutiveFailures ?? 3;
	const probeTimeoutMs = options.probeTimeoutMs ?? AGY_STATUS_PROBE_TIMEOUT_MS;
	const probeReapMs = options.probeReapMs ?? AGY_STATUS_PROBE_REAP_MS;
	const startedAt = Date.now();
	let failures = 0;

	while (!signal.aborted) {
		await Bun.sleep(intervalMs);
		if (signal.aborted) return undefined;
		if (Date.now() - startedAt < startupGraceMs) continue;
		try {
			const probe = await probeAgyServerStatus(exe, env, cwd, probeTimeoutMs, probeReapMs, signal);
			// Abort owns the probe's fate: it has already been killed and reaped.
			if (probe.state === "aborted") return undefined;
			if (probe.state === "timeout") {
				failures += 1;
				if (failures >= maxConsecutiveFailures) {
					return `agy_server_status_timeout pid=${childPid} consecutive=${failures} probeTimeoutMs=${probeTimeoutMs}`;
				}
				continue;
			}
			const status = parseAgyServerStatus(probe.exitCode, probe.stdout, probe.stderr);
			if (status.active) {
				failures = 0;
				continue;
			}
			failures += 1;
			if (failures >= maxConsecutiveFailures) {
				return `agy_server_inactive pid=${childPid} consecutive=${failures}`;
			}
		} catch (error) {
			failures += 1;
			if (failures >= maxConsecutiveFailures) {
				return `agy_server_probe_error pid=${childPid} detail=${error instanceof Error ? error.message : String(error)}`;
			}
		}
	}
	return undefined;
}

function parseGjcVersion(output: string): string | undefined {
	return output.match(/\b(\d+\.\d+\.\d+)\b/)?.[1];
}

async function versionOf(
	exe: string,
	env: NodeJS.ProcessEnv,
	cwd: string,
	parse: (output: string) => string | undefined,
): Promise<string | undefined> {
	const child = Bun.spawn([exe, "--version"], { cwd, env, stdout: "pipe", stderr: "pipe" });
	const [exitCode, stdout, stderr] = await Promise.all([
		child.exited,
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
	]);
	if (exitCode !== 0) return undefined;
	return parse(stdout || stderr);
}

/** How long the broker process group gets to stop on SIGTERM before the host escalates to SIGKILL. Under TimeoutStopSec=30s. */
export const BROKER_STOP_GRACE_MS = 20_000;

/** Test seams; production uses the real watchdog and grace. */
export interface ForegroundBrokerStopControl {
	requested(): boolean;
	setHandler(handler: () => void): void;
	close(): Promise<void>;
}

async function installBrokerStopControl(): Promise<ForegroundBrokerStopControl | undefined> {
	let handler: (() => void) | undefined;
	let requested = false;
	const endpoint = await installUpStopEndpoint({
		onStop: () => {
			if (handler === undefined) {
				requested = true;
				return;
			}
			handler();
		},
	});
	if (endpoint === undefined) return undefined;
	return {
		requested: () => requested,
		setHandler(next) {
			handler = next;
			if (requested) {
				requested = false;
				next();
			}
		},
		close: () => endpoint.close(),
	};
}

export type ForegroundBrokerOptions = {
	readonly watchdog?: (childPid: number, signal: AbortSignal) => Promise<string | undefined>;
	readonly stopGraceMs?: number;
	readonly stopControl?: ForegroundBrokerStopControl;
};

export async function runForegroundBroker(
	exe: string,
	agentDir: string,
	env: NodeJS.ProcessEnv,
	cwd: string,
	options: ForegroundBrokerOptions = {},
	args: readonly string[] = [exe, "sdk", "broker", "run", "--agent-dir", agentDir],
): Promise<number> {
	// Install the up-launched stop endpoint before spawning the broker group so a
	// stop request arriving before the child exists cannot leave an orphan group.
	const stopControl = options.stopControl ?? (await installBrokerStopControl());
	if (stopControl?.requested()) {
		await stopControl.close();
		return 0;
	}
	let stopForeground: (() => void) | undefined;
	stopControl?.setHandler(() => {
		if (stopForeground === undefined) process.exit(0);
		stopForeground();
	});
	// Own the broker's private group. Lifecycle hosts may detach into their own
	// groups; broker-group exit alone does not prove those hosts have exited.
	// Linux additionally retains systemd's cgroup cleanup fence.
	const child = Bun.spawn([...args], {
		cwd,
		env,
		stdin: "inherit",
		stdout: "inherit",
		stderr: "inherit",
		detached: true,
	});
	const stopGraceMs = options.stopGraceMs ?? BROKER_STOP_GRACE_MS;
	let killTimer: ReturnType<typeof setTimeout> | undefined;
	let stopRequested = false;
	let killSent = false;
	const forceKill = () => {
		if (killSent || !processGroupExists(child.pid)) return;
		killSent = true;
		console.error(`broker_host_stop_timeout pid=${child.pid} graceMs=${stopGraceMs} action=SIGKILL`);
		signalProcessGroup(child.pid, "SIGKILL");
	};
	// SIGTERM, then SIGKILL if the broker group has not exited within the grace,
	// so a wedged broker or surviving session host cannot outlive its lease.
	const stop = (signal: NodeJS.Signals) => {
		if (stopRequested) return;
		stopRequested = true;
		signalProcessGroup(child.pid, signal);
		killTimer = setTimeout(forceKill, stopGraceMs);
	};
	stopForeground = () => stop("SIGTERM");
	// Publish startup only after signal forwarding is installed; supervisors may stop on this marker.
	process.on("SIGTERM", stop);
	process.on("SIGINT", stop);
	const envKeys = Object.keys(env).sort().join(",");
	console.log(`broker_host_started gjc=${exe} agentDir=${agentDir} pid=${child.pid} env_keys=${envKeys}`);
	const watching = new AbortController();
	const watchdog =
		options.watchdog ??
		((childPid: number, signal: AbortSignal) =>
			watchBrokerLiveness({ childPid, discoveryPath: join(agentDir, "sdk", "broker.json"), signal }));
	let unresponsive: string | undefined;
	void watchdog(child.pid, watching.signal).then(
		(reason) => {
			if (reason === undefined || watching.signal.aborted) return;
			unresponsive = reason;
			console.error(`broker_host_unresponsive ${reason}; restarting broker`);
			stop("SIGTERM");
		},
		(error) => console.error(`broker_watchdog_failed ${error instanceof Error ? error.message : String(error)}`),
	);
	try {
		const exitCode = await child.exited;
		console.log(`broker_host_child_exit pid=${child.pid} code=${exitCode}`);
		// A watchdog restart is a failure even when the broker stopped cleanly on SIGTERM.
		return unresponsive === undefined ? exitCode : 1;
	} finally {
		watching.abort();
		// A broker may exit without a watchdog or service signal while its session
		// hosts remain alive. Reap the private group on every exit path.
		if (!stopRequested) stop("SIGTERM");
		if (!(await waitForProcessGroupExit(child.pid, stopGraceMs))) {
			forceKill();
			if (!(await waitForProcessGroupExit(child.pid, 1_000)))
				console.error(`broker_host_group_cleanup_failed pid=${child.pid} action=service_restart`);
		}
		if (killTimer) clearTimeout(killTimer);
		process.off("SIGTERM", stop);
		process.off("SIGINT", stop);
		await stopControl?.close();
	}
}

function signalProcessGroup(pid: number, signal: NodeJS.Signals): void {
	try {
		process.kill(-pid, signal);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code !== "ESRCH")
			console.error(
				`broker_host_group_signal_failed pid=${pid} signal=${signal} code=${(error as NodeJS.ErrnoException).code ?? "unknown"}`,
			);
	}
}

function processGroupExists(pid: number): boolean {
	// `pid` is the broker's private process-group id; this only waits for that
	// group to drain and is never used as proof of session or lease ownership.
	try {
		process.kill(-pid, 0);
		return true;
	} catch (error) {
		return (error as NodeJS.ErrnoException).code !== "ESRCH";
	}
}

async function waitForProcessGroupExit(pid: number, timeoutMs: number): Promise<boolean> {
	const deadline = Date.now() + timeoutMs;
	while (processGroupExists(pid)) {
		if (Date.now() >= deadline) return false;
		await Bun.sleep(Math.min(25, deadline - Date.now()));
	}
	return true;
}
