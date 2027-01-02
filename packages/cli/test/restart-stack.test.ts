import { expect, spyOn, test } from "bun:test";
import * as fs from "node:fs/promises";
import { chmod, mkdir, mkdtemp, readdir, readFile, readlink, rm, symlink, writeFile } from "node:fs/promises";

import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease, homeLayout, type Lease, LeaseHeldError, type LeaseName, leaseHeld } from "@gajae-gateway/home";
import { encodeFrame, FrameDecoder, PROFILE_VERSION, ProtocolError } from "@gajae-gateway/protocol";

import { main } from "../src/main";
import {
	type CycleGateProbe,
	defaultServiceProbe,
	describeBlockedRestartCycle,
	effectiveRestartState,
	launchRestartStack,
	parseSystemdJobs,
	RESTART_CYCLE_SETTLE_ENV,
	type RestartReceipt,
	readRestartReceipt,
	recoverRestartStack,
	renderRestartReceipt,
	restartReceiptPath,
	runRestartStack,
	supervisorArgv,
	waitForCycleGates,
} from "../src/restart-stack";

import { launchAgentPlistPath, restartOrder, serviceSpecs, systemdUnitName, systemdUnitPath } from "../src/services";

const DEPLOYED_AT = Date.parse("2026-08-29T06:40:00.000Z");
const BIN_DIR = "/opt/gajaeway/bin";
const STOPPED = { status: "stopped" } as const;
const LEASES: Partial<Record<string, LeaseName>> = {
	broker: "broker",
	gateway: "gateway",
	"adapter-discord": "adapter-discord",
	"adapter-slack": "adapter-slack",
	"adapter-telegram": "adapter-telegram",
};

async function tempHome(): Promise<{ home: string; cleanup: () => Promise<void> }> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-restart-"));
	const provisionDir = join(home, "broker", "provision");
	await mkdir(provisionDir, { recursive: true });
	await writeFile(join(provisionDir, "manifest.json"), "{}\n", "utf8");
	// Installed adapters are units that can actually start; the unconfigured case has its
	// own test and removes one of these files.
	for (const adapter of ["discord", "slack", "telegram"])
		await writeFile(join(home, `adapter-${adapter}.json`), "{}\n", "utf8");
	return { home, cleanup: () => rm(home, { recursive: true, force: true }) };
}

async function runMainProbe(options: {
	readonly projectDir: string;
	readonly home: string;
	readonly script: string;
	readonly env?: NodeJS.ProcessEnv;
}): Promise<{ readonly stdout: string; readonly stderr: string; readonly exitCode: number }> {
	const env: NodeJS.ProcessEnv = { ...process.env };
	delete env.GAJAEWAY_BIN_DIR;
	delete env.GAJAEWAY_LAUNCH_AGENTS_DIR;
	delete env.GAJAEWAY_GJC_VERSION_TO_PIN;
	Object.assign(env, {
		HOME: options.home,
		GAJAEWAY_HOME: options.home,
		PWD: options.projectDir,
		...(options.env ?? {}),
	});
	const probe = Bun.spawn([process.execPath, "-e", options.script], {
		cwd: options.projectDir,
		env,
		stdin: "ignore",
		stdout: "pipe",
		stderr: "pipe",
	});
	const [stdout, stderr, exitCode] = await Promise.all([
		new Response(probe.stdout).text(),
		new Response(probe.stderr).text(),
		probe.exited,
	]);
	return { stdout, stderr, exitCode };
}

async function fakeHost(options: {
	home: string;
	platform?: "darwin" | "linux";
	stuck?: ReadonlySet<string>;
	fail?: string;
	installed?: (label: string) => Promise<boolean>;
	cycleProbe?: CycleGateProbe;
}) {
	let clock = Date.now();
	const ran: string[] = [];
	const binaryPaths: string[] = [];
	const pids = new Map<string, number>();
	const leases = new Map<LeaseName, Lease>();
	for (const spec of serviceSpecs()) pids.set(spec.label, spec.id === "admin" ? 7000 : process.pid);

	const restart = async (id: string): Promise<void> => {
		const spec = serviceSpecs().find((candidate) => candidate.id === id);
		if (spec !== undefined && options.stuck?.has(spec.label)) return;
		const leaseName = LEASES[id];
		if (leaseName !== undefined) {
			await leases.get(leaseName)?.release();
			leases.set(leaseName, await acquireLease(options.home, leaseName));
		}
		if (spec !== undefined) {
			if (id === "admin") pids.set(spec.label, (pids.get(spec.label) ?? 0) + 1);
			else pids.set(spec.label, process.pid);
		}
		clock = Date.now();
	};

	return {
		ran,
		binaryPaths,
		close: async () => {
			for (const lease of leases.values()) await lease.release();
		},
		options: {
			home: options.home,
			id: "test-run",
			platform: options.platform ?? "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: options.home },
			launchAgentsDir: join(options.home, "agents"),
			unitDir: join(options.home, "units"),
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms: number) => {
				clock += ms;
			},
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			runner: async (command: readonly string[]) => {
				const commandTarget = command.at(-1) ?? "";
				const spec = serviceSpecs().find(
					(candidate) =>
						candidate.label === commandTarget.split("/").at(-1) || systemdUnitName(candidate) === commandTarget,
				);
				const label = spec?.label ?? commandTarget;
				ran.push(label);
				const isStop = command[1] === "bootout" || (command[0] === "systemctl" && command.includes("stop"));
				if (isStop && spec !== undefined) {
					const leaseName = LEASES[spec.id];
					if (leaseName !== undefined) {
						await leases.get(leaseName)?.release();
						leases.delete(leaseName);
					}
					pids.delete(spec.label);
					return 0;
				}
				if (label === options.fail) return 3;
				if (options.platform === "linux" && spec?.id === "gateway") {
					for (const candidate of serviceSpecs()) await restart(candidate.id);
				} else if (spec !== undefined && !options.stuck?.has(label)) await restart(spec.id);
				return 0;
			},
			probe: async (label: string) => {
				const pid = pids.get(label);
				return pid === undefined ? STOPPED : { pid };
			},
			binaryModifiedAt: async (path: string) => {
				binaryPaths.push(path);
				return DEPLOYED_AT;
			},
			isServiceInstalled: options.installed ?? (async () => true),
			cycleProbe: options.cycleProbe ?? (async () => ({ phase: "idle", gates: [] })),
		},
	};
}

type ManagerProbeFailureMode = "failed" | "timeout" | "invalid" | "restart-delay";

async function installDefaultManagerProbe(options: {
	platform: "darwin" | "linux";
	binDir: string;
	mode: ManagerProbeFailureMode;
}): Promise<void> {
	const gateway = serviceSpecs().find((spec) => spec.id === "gateway");
	const broker = serviceSpecs().find((spec) => spec.id === "broker");
	if (gateway === undefined || broker === undefined) throw new Error("service spec not found");
	const behavior =
		options.mode === "restart-delay"
			? options.platform === "darwin"
				? "printf 'state = waiting\\n'; exit 0"
				: "printf '0\\n'; exit 0"
			: options.mode === "timeout"
				? "exec sleep 10"
				: options.mode === "invalid"
					? options.platform === "darwin"
						? "printf 'state = running\\n'; exit 0"
						: "printf 'not-a-main-pid\\n'; exit 0"
					: options.platform === "darwin"
						? "printf 'Failed to connect to launchd\\n' >&2; exit 1"
						: "printf 'Failed to connect to bus\\n' >&2; exit 1";
	const gatewayPattern = `*${options.platform === "darwin" ? gateway.label : systemdUnitName(gateway)}*`;
	const brokerPattern = `*${options.platform === "darwin" ? broker.label : systemdUnitName(broker)}*`;
	const stoppedBroker =
		options.platform === "darwin" ? "printf 'Could not find service\\n' >&2; exit 113" : "printf '0\\n'";
	const script = [
		"#!/bin/sh",
		'printf \'%s\\n\' "$*" >> "$PROBE_ARGS"',
		'case "$*" in',
		`  ${gatewayPattern}) ${behavior} ;;`,
		`  ${brokerPattern}) ${stoppedBroker} ;;`,
		`  *) ${stoppedBroker} ;;`,
		"esac",
		"",
	].join("\n");
	const command = join(options.binDir, options.platform === "darwin" ? "launchctl" : "systemctl");
	await writeFile(command, script);
	await chmod(command, 0o755);
}

test("defaultServiceProbe reads MainPID from launchd and systemd", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);
	const argsPath = join(home, "probe-args");
	const previousPath = process.env.PATH;
	const previousArgsPath = process.env.PROBE_ARGS;
	try {
		const launchctl = join(binDir, "launchctl");
		await writeFile(
			launchctl,
			"#!/bin/sh\nprintf '%s\\n' \"$*\" > \"$PROBE_ARGS\"\nprintf 'state = running\\n pid = 4242;\\n'\n",
		);
		await chmod(launchctl, 0o755);
		const systemctl = join(binDir, "systemctl");
		await writeFile(systemctl, "#!/bin/sh\nprintf '%s\\n' \"$*\" > \"$PROBE_ARGS\"\nprintf '5252\\n'\n");
		await chmod(systemctl, 0o755);
		process.env.PATH = `${binDir}:${previousPath ?? ""}`;
		process.env.PROBE_ARGS = argsPath;

		const gateway = serviceSpecs().find((spec) => spec.id === "gateway");
		if (!gateway) throw new Error("gateway service spec not found");
		expect(await defaultServiceProbe("darwin", 501)(gateway.label)).toEqual({ pid: 4242 });
		expect((await Bun.file(argsPath).text()).trim()).toBe(`print gui/501/${gateway.label}`);
		expect(await defaultServiceProbe("linux", 1000)(gateway.label)).toEqual({ pid: 5252 });
		expect((await Bun.file(argsPath).text()).trim()).toBe(`--user show -p MainPID --value ${systemdUnitName(gateway)}`);
	} finally {
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		if (previousArgsPath === undefined) delete process.env.PROBE_ARGS;
		else process.env.PROBE_ARGS = previousArgsPath;
		await cleanup();
	}
});

for (const platform of ["darwin", "linux"] as const) {
	for (const mode of ["failed", "timeout", "invalid"] as const) {
		test(`${platform} fail-closed stop requires positive shutdown evidence when the manager probe is ${mode}`, async () => {
			const { home, cleanup } = await tempHome();
			const probeBin = join(home, "probe-bin");
			const probeArgs = join(home, "probe-args");
			const previousPath = process.env.PATH;
			const previousArgsPath = process.env.PROBE_ARGS;
			const gateway = serviceSpecs().find((spec) => spec.id === "gateway");
			const broker = serviceSpecs().find((spec) => spec.id === "broker");
			if (gateway === undefined || broker === undefined) throw new Error("service spec not found");
			const commands: string[][] = [];
			let gatewayLease: Lease | undefined;
			try {
				await mkdir(probeBin);
				await installDefaultManagerProbe({ platform, binDir: probeBin, mode });
				process.env.PATH = `${probeBin}:${previousPath ?? ""}`;
				process.env.PROBE_ARGS = probeArgs;
				gatewayLease = await acquireLease(home, "gateway");
				const gatewayStop =
					platform === "darwin"
						? ["launchctl", "bootout", `gui/501/${gateway.label}`]
						: ["systemctl", "--user", "stop", systemdUnitName(gateway)];
				const brokerStop =
					platform === "darwin"
						? ["launchctl", "bootout", `gui/501/${broker.label}`]
						: ["systemctl", "--user", "stop", systemdUnitName(broker)];
				const receipt = await runRestartStack({
					home,
					id: `default-probe-${platform}-${mode}`,
					trigger: "update",
					platform,
					uid: 501,
					binDir: BIN_DIR,
					env: { ...process.env, HOME: home },
					launchAgentsDir: join(home, "agents"),
					unitDir: join(home, "units"),
					isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
					verifyTimeoutMs: 1,
					pollMs: 1,
					runner: async (command) => {
						commands.push([...command]);
						if (command.includes("provision")) return 4;
						if (
							command.some(
								(part) => part.endsWith(`/dev.gajaeway.gateway`) || part.endsWith("gajaeway-gateway.service"),
							)
						)
							return 3;
						return 0;
					},
					prepareRestartDrain: async () => ({
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {},
						close: async () => {},
					}),
				});
				expect(commands).toHaveLength(4);
				expect(commands[2]).toEqual(gatewayStop);
				expect(commands[3]).toEqual(brokerStop);
				const detail = receipt.detail ?? "";
				expect(receipt.state).toBe("indeterminate");
				expect(detail).toContain("fail-closed gateway stop did not verify");
				expect(detail).toContain("stop command exited with status 3");
				expect(detail).toContain("no positive shutdown evidence");
				expect(detail).toContain("replacement broker stopped");
				expect(detail).not.toContain("unverified gateway stopped");
				expect(detail).not.toContain("fail-closed broker stop did not verify");
				expect(await leaseHeld(home, "gateway")).toBe(true);
				const probed = await Bun.file(probeArgs).text();
				expect(probed).toContain(platform === "darwin" ? gateway.label : systemdUnitName(gateway));
				expect(probed).toContain(platform === "darwin" ? broker.label : systemdUnitName(broker));
			} finally {
				await gatewayLease?.release();
				if (previousPath === undefined) delete process.env.PATH;
				else process.env.PATH = previousPath;
				if (previousArgsPath === undefined) delete process.env.PROBE_ARGS;
				else process.env.PROBE_ARGS = previousArgsPath;
				await cleanup();
			}
		}, 30_000);
	}
}

test.each([
	["darwin", "unknown"],
	["linux", "unknown"],
	["darwin", "held-lease"],
	["linux", "held-lease"],
	["darwin", "confirmed"],
	["linux", "confirmed"],
] as const)("%s shutdown evidence=%s preserves nonzero stop status", async (platform, evidence) => {
	const { home, cleanup } = await tempHome();
	let gatewayLease: Lease | undefined;
	let clock = Date.now();
	const commands: string[][] = [];
	try {
		if (evidence === "held-lease") gatewayLease = await acquireLease(home, "gateway");
		const receipt = await runRestartStack({
			home,
			id: `stop-evidence-${platform}-${evidence}`,
			trigger: "update",
			platform,
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			unitDir: join(home, "units"),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			verifyTimeoutMs: 1,
			pollMs: 1,
			now: () => clock,
			sleep: async (ms) => {
				clock += ms;
			},
			runner: async (command) => {
				commands.push([...command]);
				if (command.includes("provision")) return 4;
				return command.some((part) => part.endsWith("/dev.gajaeway.gateway") || part === "gajaeway-gateway.service")
					? 3
					: 0;
			},
			probe: async (label) => (label === "dev.gajaeway.gateway" && evidence === "unknown" ? undefined : STOPPED),
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {},
				close: async () => {},
			}),
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("stop command exited with status 3");
		expect(commands).toHaveLength(4);
		expect(receipt.detail).not.toContain("unverified gateway stopped");
		expect(receipt.detail).toContain("replacement broker stopped");
		expect(receipt.detail).toContain(
			evidence === "confirmed"
				? "no proof that an automatic restart is suppressed"
				: evidence === "held-lease"
					? "lease is still held"
					: "no positive shutdown evidence",
		);
		expect((await readRestartReceipt(home))?.detail).toBe(receipt.detail);
	} finally {
		await gatewayLease?.release();
		await cleanup();
	}
});

test.each([
	["darwin", "missing"],
	["linux", "missing"],
	["darwin", "legacy"],
	["linux", "legacy"],
] as const)("%s failed gateway stop during automatic-restart delay stops replacement broker with %s drain", async (platform, drain) => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, platform });
	const probeBin = join(home, "probe-bin");
	const previousPath = process.env.PATH;
	const previousArgsPath = process.env.PROBE_ARGS;
	const commands: string[][] = [];
	try {
		await mkdir(probeBin);
		await installDefaultManagerProbe({ platform, binDir: probeBin, mode: "restart-delay" });
		process.env.PATH = `${probeBin}:${previousPath ?? ""}`;
		process.env.PROBE_ARGS = join(home, "probe-args");
		const managerProbe = defaultServiceProbe(platform, 501);
		const receipt = await runRestartStack({
			...host.options,
			id: `restart-delay-${platform}-${drain}`,
			trigger: "update",
			verifyTimeoutMs: 1,
			pollMs: 1,
			runner: async (command) => {
				commands.push([...command]);
				if (command.some((part) => part.endsWith("/dev.gajaeway.gateway") || part === "gajaeway-gateway.service"))
					return 3;
				if (command.includes("provision")) return 0;
				if (command[1] === "bootstrap")
					return host.options.runner(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
				return host.options.runner(command);
			},
			probe: async (label) => (label === "dev.gajaeway.gateway" ? managerProbe(label) : host.options.probe(label)),
			prepareRestartDrain: async () => {
				if (drain === "legacy") throw new ProtocolError("unknown_verb", "old gateway has no drain verb");
				return undefined;
			},
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.drainPrepared).toBe(false);
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.broker")?.result).toBe("ok");
		expect(receipt.detail).toContain("stop command exited with status 3");
		expect(receipt.detail).toContain("no proof that an automatic restart is suppressed");
		expect(receipt.detail).toContain("replacement broker stopped");
		expect(receipt.detail).not.toContain("unverified gateway stopped");
		expect(commands.at(-1)).toEqual(
			platform === "darwin"
				? ["launchctl", "bootout", "gui/501/dev.gajaeway.broker"]
				: ["systemctl", "--user", "stop", "gajaeway-broker.service"],
		);
		expect(await leaseHeld(home, "gateway")).toBe(false);
		expect(await leaseHeld(home, "broker")).toBe(false);
		expect(await readRestartReceipt(home)).toEqual(receipt);
	} finally {
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		if (previousArgsPath === undefined) delete process.env.PROBE_ARGS;
		else process.env.PROBE_ARGS = previousArgsPath;
		await host.close();
		await cleanup();
	}
});

test("systemd job output is parsed without mistaking the empty summary for a job", () => {
	expect(parseSystemdJobs("No jobs running.\n")).toEqual([]);
	expect(parseSystemdJobs(" 42 gajaeway-gateway.service restart running\n")).toEqual([
		{ id: 42, unit: "gajaeway-gateway.service" },
	]);
});

test("a timed-out systemd command continues only after the manager reports no matching jobs", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "fake-bin");
	await mkdir(binDir);
	const systemctl = join(binDir, "systemctl");
	await writeFile(
		systemctl,
		'#!/bin/sh\ncase "$2" in\n  restart) exec /bin/sleep 30 ;;\n  list-jobs) printf "No jobs running.\\n" ;;\n  *) exit 0 ;;\nesac\n',
	);
	await chmod(systemctl, 0o755);
	const host = await fakeHost({ home, platform: "linux" });
	const previousPath = process.env.PATH;
	try {
		process.env.PATH = `${binDir}:${previousPath ?? ""}`;
		const receipt = await runRestartStack({
			...host.options,
			platform: "linux",
			runner: undefined,
			commandTimeoutMs: 20,
		});
		expect(receipt.state).toBe("stale");
		expect(receipt.steps[0]?.result).toBe("stale");
		expect(receipt.steps[0]?.detail).toContain("no lease owner after restart");
	} finally {
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		await host.close();
		await cleanup();
	}
});

test("a timed-out launchd command retains the drain until explicit operator recovery", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "fake-bin");
	await mkdir(binDir);
	const launchctl = join(binDir, "launchctl");
	await writeFile(launchctl, "#!/bin/sh\nexec /bin/sleep 30\n");
	await chmod(launchctl, 0o755);
	const host = await fakeHost({ home });
	const previousPath = process.env.PATH;
	// The timeout can fire before the shell runs even its first instruction.
	const spawn = spyOn(Bun, "spawn");
	let cancelled = false;
	let closed = false;
	try {
		process.env.PATH = `${binDir}:${previousPath ?? ""}`;
		const receipt = await runRestartStack({
			...host.options,
			id: "launchd-command-timeout",
			runner: undefined,
			// Allow a loaded macOS runner to start sh and write child.pid before
			// timing out the fake launchctl's 30-second sleep.
			commandTimeoutMs: 500,
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("launchd operation could not be confirmed");
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		const index = spawn.mock.calls.findIndex(([cmd]) => Array.isArray(cmd) && cmd[0] === "launchctl");
		expect(index).toBeGreaterThanOrEqual(0);
		const child = spawn.mock.results[index]?.value as Bun.Subprocess;
		expect(child.pid).toBeGreaterThan(0);
		expect(() => process.kill(child.pid, 0)).toThrow();
		expect(await leaseHeld(home, "update")).toBe(false);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
		const recovered = await recoverRestartStack({
			home,
			confirmServiceManagerSettled: true,
		});
		expect(recovered.state).toBe("failed");
		expect(recovered.detail).toContain("operator recovered");
	} finally {
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		spawn.mockRestore();
		await host.close();
		await cleanup();
	}
});

test("an unverified gateway restart keeps the drain recoverable", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, fail: "dev.gajaeway.gateway" });
	let cancelled = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "unverified-gateway-restart",
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {},
			}),
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("gateway restart did not verify");
		expect(cancelled).toBe(false);
		expect(await leaseHeld(home, "update")).toBe(false);
		const gatewayLease = await acquireLease(home, "gateway");
		try {
			await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
				"full-stack broker recovery requires stopping the unverified gateway",
			);
			expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
		} finally {
			await gatewayLease.release();
		}
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
	} finally {
		await host.close();
		await cleanup();
	}
});

test.each([
	true,
	false,
])("recovery refuses a reachable old gateway without a lease, persisted marker=%s", async (marked) => {
	const { home, cleanup } = await tempHome();
	const socketPath = join(home, "gateway.sock");
	let hellos = 0;
	let cancellations = 0;
	const listener = Bun.listen<{ decoder: FrameDecoder }>({
		unix: socketPath,
		socket: {
			open(socket) {
				socket.data = { decoder: new FrameDecoder() };
			},
			data(socket, bytes) {
				for (const frame of socket.data.decoder.feed(Buffer.from(bytes).toString("utf8"))) {
					if (frame.type === "hello") {
						hellos++;
						socket.write(
							encodeFrame({
								v: PROFILE_VERSION,
								type: "negotiated",
								payload: { profileVersion: PROFILE_VERSION, capabilities: [] },
							}),
						);
					}
					if (frame.type === "request" && frame.verb === "gateway.restart.cancel") {
						cancellations++;
						socket.write(
							encodeFrame({ v: PROFILE_VERSION, type: "response", id: frame.id, result: { cancelled: true } }),
						);
					}
				}
			},
		},
	});
	try {
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: "interrupted-broker-mutation",
				trigger: "update",
				state: "running",
				drainPrepared: true,
				platform: "darwin",
				requestedAt: new Date().toISOString(),
				steps: [
					{
						label: "dev.gajaeway.broker",
						result: "pending",
						...(marked ? { brokerRecoveryState: "recovery_required" } : {}),
					},
					{ label: "dev.gajaeway.gateway", result: "pending" },
				],
			}),
		);
		expect(await leaseHeld(home, "gateway")).toBe(false);
		await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
			"full-stack broker recovery requires stopping the unverified gateway",
		);
		expect(hellos).toBe(1);
		expect(cancellations).toBe(0);
		expect((await readRestartReceipt(home))?.state).toBe("running");
	} finally {
		listener.stop(true);
		await cleanup();
	}
});

test("restarting the gateway as part of the sequence still completes the remaining labels", async () => {
	const { home, cleanup } = await tempHome();
	try {
		const caller = Bun.spawn([process.execPath, join(import.meta.dir, "fixtures/restart-stack-caller.ts")], {
			detached: true,
			stdout: "pipe",
			stderr: "inherit",
			env: { ...process.env, GAJAEWAY_HOME: home },
		});
		expect(await caller.exited).not.toBe(0);
		expect(caller.signalCode).toBe("SIGKILL");
		expect(await new Response(caller.stdout).text()).toContain("launched");

		const deadline = Date.now() + 5_000;
		let receipt = await readRestartReceipt(home);
		while (receipt?.finishedAt === undefined && Date.now() < deadline) {
			await Bun.sleep(50);
			receipt = await readRestartReceipt(home);
		}
		expect(receipt?.state).toBe("ok");
		expect(receipt?.steps.map((step) => [step.label, step.result])).toEqual(
			restartOrder("darwin").map((spec) => [spec.label, "ok"]),
		);
		expect((await Bun.file(join(home, "ran.log")).text()).trim().split("\n")).toEqual(
			restartOrder("darwin").map((spec) => spec.label),
		);
	} finally {
		await cleanup();
	}
});

test("lease owner PID and start time verify a restarted service", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	try {
		const receipt = await runRestartStack({ ...host.options, id: "lease-success" });
		expect(await leaseHeld(home, "update")).toBe(false);
		expect(receipt.state).toBe("ok");
		expect(receipt.steps.map((step) => step.result)).toEqual(["ok", "ok", "ok", "ok", "ok", "ok"]);
		expect(receipt.steps[0]?.pid).toBe(process.pid);
		expect(Date.parse(receipt.steps[0]?.processStartedAt ?? "")).toBeGreaterThanOrEqual(DEPLOYED_AT);
		expect(host.binaryPaths).toContain(join(BIN_DIR, "gajaeway-gateway"));
	} finally {
		await host.close();
		await cleanup();
	}
});

test("restart-stack waits for persona drain before issuing service restarts", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const started = Promise.withResolvers<void>();
	const release = Promise.withResolvers<void>();
	let closed = false;
	let reattached = false;
	try {
		const running = runRestartStack({
			...host.options,
			id: "drain-before-restart",
			gatewaySocketPath: join(home, "custom-gateway.sock"),
			prepareRestartDrain: async (socketPath, restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					reattached = true;
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {},
						close: async () => {},
					};
				}
				expect(socketPath).toBe(join(home, "custom-gateway.sock"));
				expect(restartId).toBe("drain-before-restart");
				started.resolve();
				await release.promise;
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {
						throw new Error("successful gateway restart must not cancel its drain");
					},
					close: async () => {
						closed = true;
					},
				};
			},
		});
		await started.promise;
		expect(host.ran).toEqual([]);
		release.resolve();
		const receipt = await running;
		expect(receipt.state).toBe("ok");
		expect(host.ran).toContain("dev.gajaeway.broker");
		expect(closed).toBe(true);
		expect(reattached).toBe(true);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("restart-stack retries drain reattachment while the replacement gateway socket starts", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	let reattachAttempts = 0;
	let replacementCancelled = false;
	let originalCancelled = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "retry-gateway-reattach",
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					reattachAttempts++;
					if (reattachAttempts < 3) return undefined;
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							replacementCancelled = true;
						},
						close: async () => {},
					};
				}
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {
						originalCancelled = true;
					},
					close: async () => {},
				};
			},
		});
		expect(receipt.state).toBe("ok");
		expect(reattachAttempts).toBe(3);
		expect(replacementCancelled).toBe(true);
		expect(originalCancelled).toBe(false);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("restart-stack stays in progress until the replacement gateway confirms drain release", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const reattachStarted = Promise.withResolvers<void>();
	const finishReattach = Promise.withResolvers<void>();
	try {
		const running = runRestartStack({
			...host.options,
			id: "restart-drain-status",
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					reattachStarted.resolve();
					await finishReattach.promise;
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {},
						close: async () => {},
					};
				}
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {
						throw new Error("successful gateway restart must not cancel its drain");
					},
					close: async () => {},
				};
			},
		});
		await reattachStarted.promise;
		const inProgress = await readRestartReceipt(home);
		if (inProgress === undefined) throw new Error("restart receipt was not persisted before reattachment");
		expect(inProgress.state).toBe("running");
		expect(inProgress.finishedAt).toBeUndefined();
		expect(await effectiveRestartState(inProgress, home)).toBe("running");

		finishReattach.resolve();
		const receipt = await running;
		expect(receipt.state).toBe("ok");
		expect(receipt.finishedAt).toBeDefined();
	} finally {
		finishReattach.resolve();
		await host.close();
		await cleanup();
	}
});

test("restart-stack keeps the receipt indeterminate when the replacement socket never becomes ready", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	let reattachAttempts = 0;
	let originalCancelled = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "gateway-reattach-timeout",
			pollMs: 10,
			verifyTimeoutMs: 20,
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					reattachAttempts++;
					return undefined;
				}
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {
						originalCancelled = true;
					},
					close: async () => {},
				};
			},
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("replacement gateway socket did not become ready");
		expect(reattachAttempts).toBe(3);
		expect(originalCancelled).toBe(false);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("restart-stack reports failed replacement socket probes after 90 seconds without a timeout override", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const { verifyTimeoutMs: _, ...options } = host.options;
	const probes: number[] = [];
	try {
		const receipt = await runRestartStack({
			...options,
			id: "gateway-reattach-missing",
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					probes.push(options.now());
					prepareOptions.onSocketUnavailable?.("ENOENT");
					return undefined;
				}
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {},
					close: async () => {},
				};
			},
		});
		expect(receipt.state).toBe("indeterminate");
		expect(probes).toHaveLength(91);
		expect(receipt.detail).toContain("elapsedMs=90000 attempts=91 lastSocketError=ENOENT");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("restart-stack waits for an in-flight service command before releasing a superseded drain", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const commandStarted = Promise.withResolvers<void>();
	const finishCommand = Promise.withResolvers<void>();
	const superseded = new AbortController();
	const commands: string[][] = [];
	let commandFinished = false;
	let drainCancelled = false;
	let drainClosed = false;
	try {
		const running = runRestartStack({
			...host.options,
			id: "settle-command-before-takeover",
			binDir: join(home, "bin"),
			prepareRestartDrain: async () => ({
				superseded: superseded.signal,
				assertActive: async () => {},
				cancel: async (options) => {
					expect(commandFinished).toBe(true);
					expect(options).toEqual({ transferOnly: true });
					drainCancelled = true;
				},
				close: async () => {
					expect(commandFinished).toBe(true);
					drainClosed = true;
				},
			}),
			runner: async (command) => {
				commands.push([...command]);
				commandStarted.resolve();
				await finishCommand.promise;
				commandFinished = true;
				return 0;
			},
		});
		await commandStarted.promise;
		superseded.abort(new Error("owner restart requested"));
		await Bun.sleep(10);
		expect(drainCancelled).toBe(false);
		expect(drainClosed).toBe(false);
		expect(commands).toHaveLength(1);
		finishCommand.resolve();
		const receipt = await running;
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("handed off to an owner restart");
		expect(receipt.steps[0]?.detail).toContain("owner restart requested");
		expect(receipt.steps[0]?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(drainCancelled).toBe(true);
		expect(drainClosed).toBe(true);
		expect(commands).toHaveLength(1);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		finishCommand.resolve();
		await host.close();
		await cleanup();
	}
});

test("a settled handoff without broker replacement can finalize the supervisor receipt", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, installed: async (label) => label === "dev.gajaeway.adapter-discord" });
	const superseded = new AbortController();
	let transferred = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "uncommitted-owner-handoff",
			runner: async (command) => {
				const status = await host.options.runner(command);
				superseded.abort(new Error("owner restart requested"));
				return status;
			},
			prepareRestartDrain: async () => ({
				superseded: superseded.signal,
				assertActive: async () => {},
				cancel: async (options) => {
					expect(options).toEqual({ transferOnly: true });
					transferred = true;
				},
				close: async () => {},
			}),
		});
		expect(transferred).toBe(true);
		expect(receipt.state).toBe("failed");
		expect(receipt.steps[0]?.result).toBe("skipped");
		expect(receipt.steps.some((step) => step.brokerRecoveryState !== undefined)).toBe(false);
		expect((await readRestartReceipt(home))?.state).toBe("failed");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("a committed settled handoff retains usable broker replacement recovery evidence", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const superseded = new AbortController();
	const gatewayLease = await acquireLease(home, "gateway");
	let transfers = 0;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "committed-owner-handoff",
			trigger: "update",
			runner: async (command) => {
				if (command.includes("provision")) return 0;
				if (command[1] === "bootstrap")
					return host.options.runner(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
				const status = await host.options.runner(command);
				if (command.at(-1)?.includes("adapter-discord")) superseded.abort(new Error("owner restart requested"));
				return status;
			},
			prepareRestartDrain: async () => ({
				superseded: superseded.signal,
				assertActive: async () => {},
				cancel: async (options) => {
					expect(options).toEqual({ transferOnly: true });
					const persisted = await readRestartReceipt(home);
					expect(persisted?.state).toBe("indeterminate");
					expect(persisted?.steps[0]?.brokerRecoveryState).toBe("recovery_required");
					transfers++;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(transfers).toBe(1);
		expect(closed).toBe(true);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("handed off to an owner restart");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.steps[0]?.result).toBe("ok");
		expect(receipt.steps[0]?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.steps[0]?.brokerRecoveryReason).toBe("owner restart requested");
		expect(await readRestartReceipt(home)).toEqual(receipt);
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(runRestartStack({ ...host.options, id: "would-overwrite-recovery" })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		expect(await readRestartReceipt(home)).toEqual(receipt);
		await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
			"full-stack broker recovery requires stopping the unverified gateway",
		);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
		await gatewayLease.release();
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
		expect(recovered.detail).toContain("operator recovered");
	} finally {
		await gatewayLease.release();
		await host.close();
		await cleanup();
	}
});

test("manual supersession between broker verification and the next step preserves recoverable commitment", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const superseded = new AbortController();
	const gatewayLease = await acquireLease(home, "gateway");
	const rename = fs.rename;
	let supersededAfterVerification = false;
	let transferred = false;
	// Settle the successful broker-step receipt write before superseding the
	// supervisor, so the next step sees supersession outside its command catch.
	const persist = spyOn(fs, "rename").mockImplementation(async (source, destination) => {
		await rename(source, destination);
		if (destination !== restartReceiptPath(home) || superseded.signal.aborted) return;
		const receipt = await readRestartReceipt(home);
		const broker = receipt?.steps.find((step) => step.label === "dev.gajaeway.broker");
		if (broker?.result !== "ok") return;
		expect(broker.brokerRecoveryState).toBeUndefined();
		supersededAfterVerification = true;
		superseded.abort(new Error("owner restart requested between steps"));
	});
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "manual-between-step-handoff",
			prepareRestartDrain: async () => ({
				superseded: superseded.signal,
				assertActive: async () => {},
				cancel: async (options) => {
					expect(options).toEqual({ transferOnly: true });
					const persisted = await readRestartReceipt(home);
					expect(persisted?.state).toBe("indeterminate");
					expect(persisted?.steps[0]?.brokerRecoveryState).toBe("recovery_required");
					transferred = true;
				},
				close: async () => {},
			}),
		});
		expect(supersededAfterVerification).toBe(true);
		expect(transferred).toBe(true);
		expect(host.ran).toEqual(["dev.gajaeway.broker"]);
		expect(receipt.id).toBe("manual-between-step-handoff");
		expect(receipt.trigger).toBe("manual");
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.steps[0]?.result).toBe("ok");
		expect(receipt.steps[0]?.brokerRecoveryState).toBe("recovery_required");
		expect(typeof receipt.steps[0]?.brokerRecoveryReason).toBe("string");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(await readRestartReceipt(home)).toEqual(receipt);
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(runRestartStack({ ...host.options, id: "must-not-overwrite-manual-recovery" })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
			"full-stack broker recovery requires stopping the unverified gateway",
		);
		expect(await readRestartReceipt(home)).toEqual(receipt);
		await gatewayLease.release();
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
	} finally {
		persist.mockRestore();
		await gatewayLease.release();
		await host.close();
		await cleanup();
	}
});

test("a refused settled ownership transfer retains the recovery fence", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const superseded = new AbortController();
	let transfers = 0;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "owner-transfer-refused",
			runner: async (command) => {
				const status = await host.options.runner(command);
				superseded.abort(new Error("owner restart requested"));
				return status;
			},
			prepareRestartDrain: async () => ({
				superseded: superseded.signal,
				assertActive: async () => {},
				cancel: async (options) => {
					expect(options).toEqual({ transferOnly: true });
					transfers++;
					throw new Error("gateway did not confirm restart-drain ownership transfer");
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(transfers).toBe(1);
		expect(closed).toBe(true);
		expect(host.ran).toEqual(["dev.gajaeway.broker"]);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("ownership transfer failed");
		expect(receipt.steps[0]?.brokerRecoveryState).toBe("recovery_required");
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("macOS restarts gateway last so the old gateway holds the drain through adapter restarts", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const order: string[] = [];
	let drainClosed = false;
	let reattached = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "gateway-last-for-drain",
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					reattached = true;
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {},
						close: async () => {},
					};
				}
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {
						throw new Error("successful gateway restart must not cancel its drain");
					},
					close: async () => {
						drainClosed = true;
					},
				};
			},
			runner: async (command) => {
				const label = command.at(-1)?.split("/").at(-1);
				if (!label) throw new Error("restart command has no service label");
				order.push(label);
				if (label === "dev.gajaeway.gateway") {
					expect(order).toEqual([
						"dev.gajaeway.broker",
						"dev.gajaeway.adapter-discord",
						"dev.gajaeway.adapter-slack",
						"dev.gajaeway.adapter-telegram",
						"dev.gajaeway.admin",
						"dev.gajaeway.gateway",
					]);
					expect(drainClosed).toBe(false);
				}
				return await host.options.runner(command);
			},
		});
		expect(receipt.state).toBe("ok");
		expect(order.at(-1)).toBe("dev.gajaeway.gateway");
		expect(drainClosed).toBe(true);
		expect(reattached).toBe(true);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("restart-stack fences a stale supervisor before restarting the gateway", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	let assertions = 0;
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "fenced-supervisor",
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					assertions++;
					if (assertions > 1) throw new Error("restart drain ownership was transferred");
				},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("old gateway drain retained");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.steps[1]?.detail).toContain("restart drain ownership was transferred");
		expect(assertions).toBe(2);
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		expect(host.ran).toEqual(["dev.gajaeway.broker"]);
		expect(receipt.steps[0]?.result).toBe("ok");
		expect(receipt.steps[0]?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.steps.slice(2).every((step) => step.result === "skipped")).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("manual broker supersession after a settled start transfers the fence", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	const drainController = new AbortController();
	let brokerLease: Lease | undefined;
	let drainCancelled = false;
	let drainClosed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "manual-broker-superseded-after-start",
			trigger: "manual",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command.at(-1)?.includes("dev.gajaeway.broker")) {
					brokerLease = await acquireLease(home, "broker");
					drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
				}
				return 0;
			},
			probe: async () => ({ pid: process.pid }),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.adapter-discord",
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 1_000,
			sleep: async () => {},
			prepareRestartDrain: async () => ({
				superseded: drainController.signal,
				assertActive: async () => {},
				cancel: async (options) => {
					expect(options).toEqual({ transferOnly: true });
					drainCancelled = true;
				},
				close: async () => {
					drainClosed = true;
				},
			}),
		});
		expect(commands.map((command) => command[1])).toEqual(["kickstart"]);
		expect(commands.at(-1)?.at(-1)).toBe("gui/501/dev.gajaeway.broker");
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("superseded");
		expect(receipt.detail).toContain("handed off to an owner restart");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("superseded");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(drainCancelled).toBe(true);
		expect(drainClosed).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("restart-stack cancels the persona drain when a service restart fails before the gateway", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, fail: "dev.gajaeway.broker" });
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "cancel-drain-on-failure",
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(receipt.state).toBe("failed");
		expect(cancelled).toBe(true);
		expect(closed).toBe(true);
		expect(host.ran).toEqual(["dev.gajaeway.broker"]);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("restart-stack cancels and closes the persona drain when receipt persistence fails", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, installed: async () => false });
	let cancelled = 0;
	let closed = 0;
	try {
		await expect(
			runRestartStack({
				...host.options,
				id: "drain-receipt-write-failure",
				prepareRestartDrain: async () => {
					await mkdir(join(home, `restart-stack.json.${process.pid}.tmp`));
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							cancelled++;
						},
						close: async () => {
							closed++;
						},
					};
				},
			}),
		).rejects.toThrow();
		expect(cancelled).toBe(1);
		expect(closed).toBe(1);
		expect(host.ran).toEqual([]);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("the first update from a pre-drain gateway records its durable-recovery bootstrap", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, installed: async (label) => label === "dev.gajaeway.gateway" });
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "legacy-gateway-update",
			trigger: "update",
			prepareRestartDrain: async (_socketPath, _restartId, trigger) => {
				expect(trigger).toBe("update");
				throw new ProtocolError("unknown_verb", "gateway restart drain is not supported");
			},
		});
		expect(receipt.state).toBe("ok");
		expect(receipt.warning).toBe("running gateway lacks restart draining; this update relies on durable turn recovery");
		expect(renderRestartReceipt(receipt)).toContain(
			"warning: running gateway lacks restart draining; this update relies on durable turn recovery",
		);
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.gateway")?.result).toBe("ok");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("restart-stack fails closed when the Gateway cannot confirm terminal delivery", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, installed: async (label) => label === "dev.gajaeway.gateway" });
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "drain-delivery-unconfirmed",
			prepareRestartDrain: async () => {
				throw new ProtocolError("verb_failed", "persona turn delivery was not confirmed before the drain deadline");
			},
		});
		expect(receipt.state).toBe("failed");
		expect(receipt.detail).toContain("persona turn delivery was not confirmed");
		expect(receipt.steps.every((step) => step.result === "skipped")).toBe(true);
		expect(host.ran).toEqual([]);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("manual restart refuses to bypass the drain on a pre-drain gateway", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "legacy-manual-restart",
			prepareRestartDrain: async () => {
				throw new ProtocolError("unknown_verb", "gateway restart drain is not supported");
			},
		});
		expect(receipt.state).toBe("failed");
		expect(receipt.detail).toContain("gateway restart drain is not supported");
		expect(receipt.steps.every((step) => step.result === "skipped")).toBe(true);
		expect(host.ran).toEqual([]);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("a matching MainPID with a lease owner predating the restart is stale", async () => {
	const { home, cleanup } = await tempHome();
	const holder = await acquireLease(home, "adapter-discord");
	const host = await fakeHost({ home, stuck: new Set(["dev.gajaeway.adapter-discord"]) });
	try {
		await Bun.sleep(2);
		const receipt = await runRestartStack({ ...host.options, id: "lease-stale" });
		expect(receipt.state).toBe("stale");
		expect(receipt.steps.map((step) => step.result)).toEqual([
			"ok",
			"stale",
			"skipped",
			"skipped",
			"skipped",
			"skipped",
		]);
		expect(receipt.steps[1]?.detail).toBe("lease owner predates this restart sequence");
		expect(host.ran).toEqual(["dev.gajaeway.broker", "dev.gajaeway.adapter-discord"]);
	} finally {
		await host.close();
		await holder.release();
		await cleanup();
	}
});

test("lease verification stats only SERVICE_SPECS binaries, never zombie ps output", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	try {
		const receipt = await runRestartStack({ ...host.options, id: "zombie-path" });
		expect(receipt.state).toBe("ok");
		expect(host.binaryPaths).toContain(join(BIN_DIR, "gajaeway-gateway"));
		expect(host.binaryPaths.some((path) => path.includes("[gajaeway-gatewa]"))).toBe(false);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("an installed adapter with no adapter config is skipped, not a failed restart", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	try {
		// A legacy install left the slack unit behind after its adapter-slack.json was
		// removed: the process exits on the credential read, so the restart must skip the
		// unit and carry on instead of failing the receipt and skipping the later services.
		await rm(join(home, "adapter-slack.json"));
		const receipt = await runRestartStack({ ...host.options, id: "unconfigured-adapter" });
		expect(receipt.state).toBe("ok");
		expect(receipt.steps.map((step) => step.result)).toEqual(["ok", "ok", "skipped", "ok", "ok", "ok"]);
		expect(receipt.steps[2]?.detail).toBe("adapter is not configured");
		expect(host.ran).not.toContain("dev.gajaeway.adapter-slack");
	} finally {
		await host.close();
		await cleanup();
	}
});

for (const platform of ["darwin", "linux"] as const) {
	test(`${platform} restart-stack removes a stale adapter definition when its config is missing`, async () => {
		const { home, cleanup } = await tempHome();
		const binDir = join(home, "bin");
		const definitionDir = join(home, platform === "darwin" ? "agents" : "units");
		const slack = serviceSpecs().find((spec) => spec.id === "adapter-slack");
		if (slack === undefined) throw new Error("adapter-slack service spec not found");
		const stalePath =
			platform === "darwin" ? launchAgentPlistPath(slack, definitionDir) : systemdUnitPath(slack, definitionDir);
		const commands: string[][] = [];
		try {
			await mkdir(binDir);
			await mkdir(definitionDir);
			await writeFile(join(binDir, slack.binary), "adapter stub");
			await writeFile(stalePath, "stale adapter definition");
			await rm(join(home, "adapter-slack.json"));
			const receipt = await runRestartStack({
				home,
				id: `${platform}-stale-unconfigured-adapter`,
				platform,
				uid: 501,
				binDir,
				env: { ...process.env, HOME: home },
				...(platform === "darwin" ? { launchAgentsDir: definitionDir } : { unitDir: definitionDir }),
				probe: async () => STOPPED,
				prepareRestartDrain: async () => ({
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {},
					close: async () => {},
				}),
				runner: async (command) => {
					commands.push([...command]);
					return 0;
				},
			});
			expect(receipt.state).toBe("ok");
			expect(commands).toEqual(
				platform === "darwin"
					? [
							["launchctl", "print", `gui/501/${slack.label}`],
							["launchctl", "bootout", `gui/501/${slack.label}`],
						]
					: [
							["systemctl", "--user", "disable", "--now", systemdUnitName(slack)],
							["systemctl", "--user", "daemon-reload"],
						],
			);
			expect(await Bun.file(stalePath).exists()).toBe(false);
		} finally {
			await cleanup();
		}
	});
}

test("a failed service-manager command fails the receipt and skips later units", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, fail: "dev.gajaeway.adapter-slack" });
	try {
		const receipt = await runRestartStack({ ...host.options, id: "failed-command" });
		expect(receipt.state).toBe("failed");
		expect(receipt.steps.map((step) => step.result)).toEqual(["ok", "ok", "failed", "skipped", "skipped", "skipped"]);
		expect(receipt.steps[2]?.detail).toBe(
			"launchctl kickstart -k gui/501/dev.gajaeway.adapter-slack exited with status 3",
		);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("systemd gateway restart verifies dependent services through their leases", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, platform: "linux" });
	try {
		const receipt = await runRestartStack({ ...host.options, id: "systemd-restart" });
		expect(host.ran).toEqual(["dev.gajaeway.broker", "dev.gajaeway.gateway"]);

		expect(receipt.state).toBe("ok");
		expect(receipt.steps.every((step) => step.result === "ok")).toBe(true);
	} finally {
		await host.close();
		await cleanup();
	}
});

for (const platform of ["darwin", "linux"] as const) {
	test(`${platform} restart-stack cleans stale service definitions deferred by --no-restart`, async () => {
		const { home, cleanup } = await tempHome();
		const binDir = join(home, "bin");
		const definitionDir = join(home, platform === "darwin" ? "agents" : "units");
		const staleAdmin = serviceSpecs().find((spec) => spec.id === "admin");
		if (!staleAdmin) throw new Error("admin service spec not found");
		const stalePath =
			platform === "darwin"
				? launchAgentPlistPath(staleAdmin, definitionDir)
				: systemdUnitPath(staleAdmin, definitionDir);
		const commands: string[][] = [];
		let drainPrepared = false;
		try {
			await mkdir(binDir);
			await mkdir(definitionDir);
			await writeFile(stalePath, "stale service definition");
			const receipt = await runRestartStack({
				home,
				id: `${platform}-stale-cleanup`,
				platform,
				uid: 501,
				binDir,
				env: { ...process.env, HOME: home },
				...(platform === "darwin" ? { launchAgentsDir: definitionDir } : { unitDir: definitionDir }),
				probe: async () => STOPPED,
				prepareRestartDrain: async () => {
					drainPrepared = true;
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {},
						close: async () => {},
					};
				},
				runner: async (command) => {
					expect(drainPrepared).toBe(true);
					commands.push([...command]);
					return 0;
				},
			});
			expect(receipt.state).toBe("ok");
			expect(receipt.steps.every((step) => step.result === "skipped")).toBe(true);
			expect(commands).toEqual(
				platform === "darwin"
					? [
							["launchctl", "print", "gui/501/dev.gajaeway.admin"],
							["launchctl", "bootout", "gui/501/dev.gajaeway.admin"],
						]
					: [
							["systemctl", "--user", "disable", "--now", "gajaeway-admin.service"],
							["systemctl", "--user", "daemon-reload"],
						],
			);
			expect(await readdir(definitionDir)).not.toContain(stalePath.split("/").at(-1));
		} finally {
			await cleanup();
		}
	});
}

test("restart-stack does not stop stale services when persona drain fails", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	const unitDir = join(home, "units");
	const admin = serviceSpecs().find((spec) => spec.id === "admin");
	if (!admin) throw new Error("admin service spec not found");
	const stalePath = systemdUnitPath(admin, unitDir);
	const commands: string[][] = [];
	try {
		await mkdir(binDir);
		await mkdir(unitDir);
		await writeFile(stalePath, "stale systemd unit");
		const receipt = await runRestartStack({
			home,
			id: "drain-fails-before-stale-cleanup",
			platform: "linux",
			binDir,
			unitDir,
			env: { ...process.env, HOME: home },
			probe: async () => STOPPED,
			prepareRestartDrain: async () => {
				throw new ProtocolError("verb_failed", "persona reply delivery was not confirmed");
			},
			runner: async (command) => {
				commands.push([...command]);
				return 0;
			},
		});
		expect(receipt.state).toBe("failed");
		expect(receipt.detail).toContain("persona turn drain failed");
		expect(commands).toEqual([]);
		expect(await Bun.file(stalePath).exists()).toBe(true);
	} finally {
		await cleanup();
	}
});

test("Linux restart-stack preserves a stale unit when systemd cannot stop it", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	const unitDir = join(home, "units");
	const admin = serviceSpecs().find((spec) => spec.id === "admin");
	if (!admin) throw new Error("admin service spec not found");
	const stalePath = systemdUnitPath(admin, unitDir);
	const commands: string[][] = [];
	let drainCancelled = false;
	let drainClosed = false;
	try {
		await mkdir(binDir);
		await mkdir(unitDir);
		await writeFile(stalePath, "stale systemd unit");
		const receipt = await runRestartStack({
			home,
			id: "failed-stale-unit-cleanup",
			platform: "linux",
			binDir,
			unitDir,
			env: { ...process.env, HOME: home },
			probe: async () => STOPPED,
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {
					drainCancelled = true;
				},
				close: async () => {
					drainClosed = true;
				},
			}),
			runner: async (command) => {
				commands.push([...command]);
				return 1;
			},
		});
		expect(receipt.state).toBe("failed");
		expect(receipt.detail).toContain("systemctl --user disable --now gajaeway-admin.service exited with status 1");
		expect(commands).toEqual([["systemctl", "--user", "disable", "--now", "gajaeway-admin.service"]]);
		expect(drainCancelled).toBe(true);
		expect(drainClosed).toBe(true);
		expect(await Bun.file(stalePath).exists()).toBe(true);
	} finally {
		await cleanup();
	}
});

test("runRestartStack and launchRestartStack refuse while the update lease is held", async () => {
	const { home, cleanup } = await tempHome();
	const holder = await acquireLease(home, "update");
	try {
		await expect(runRestartStack({ home, id: "blocked" })).rejects.toThrow("lease_held name=update");
		await expect(launchRestartStack({ home, worker: ["/bin/true"] })).rejects.toThrow("lease_held name=update");
		expect(await Bun.file(join(home, "restart-stack.json")).exists()).toBe(false);
	} finally {
		await holder.release();
		await cleanup();
	}
});
test("restart-stack CLI exits 1 when an update owns the lease", async () => {
	const { home, cleanup } = await tempHome();
	const previousHome = process.env.GAJAEWAY_HOME;
	const previousExitCode = process.exitCode;
	const originalError = console.error;
	const errors: string[] = [];
	const holder = await acquireLease(home, "update");
	try {
		process.env.GAJAEWAY_HOME = home;
		console.error = (message: unknown) => errors.push(String(message));
		await main(["ops", "restart-stack", "--run", "held"]);
		expect(process.exitCode).toBe(1);
		expect(errors.join("\n")).toContain("lease_held name=update");
		expect(await Bun.file(join(home, "restart-stack.json")).exists()).toBe(false);
	} finally {
		console.error = originalError;
		process.exitCode = previousExitCode ?? 0;

		if (previousHome === undefined) delete process.env.GAJAEWAY_HOME;
		else process.env.GAJAEWAY_HOME = previousHome;
		await holder.release();
		await cleanup();
	}
});

test("manual restart launch is fenced by the services handoff lease instead of queueing a stranded receipt", async () => {
	const { home, cleanup } = await tempHome();
	const services = await acquireLease(home, "services");
	try {
		await expect(
			launchRestartStack({
				home,
				platform: "darwin",
				worker: [process.execPath, "-e", "process.exit(0)"],
			}),
		).rejects.toThrow("lease_held name=services");
		expect(await readRestartReceipt(home)).toBeUndefined();
	} finally {
		await services.release();
		await cleanup();
	}
});

test("update restart launch reuses the services lease already held by the update", async () => {
	const { home, cleanup } = await tempHome();
	const services = await acquireLease(home, "services");
	try {
		const queued = await launchRestartStack({
			home,
			platform: "darwin",
			trigger: "update",
			servicesLeaseHeld: true,
			worker: [process.execPath, "-e", "process.exit(0)"],
		});
		expect(queued.receipt.state).toBe("queued");
		expect(queued.receipt.trigger).toBe("update");
	} finally {
		await services.release();
		await cleanup();
	}
});

test("a restart worker that loses update lease contention fails its queued receipt", async () => {
	const { home, cleanup } = await tempHome();
	const holder = await acquireLease(home, "update");
	try {
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: "raced-worker",
				trigger: "manual",
				state: "queued",
				platform: "darwin",
				requestedAt: new Date(DEPLOYED_AT).toISOString(),
				steps: restartOrder("darwin").map((spec) => ({ label: spec.label, result: "pending" })),
			}),
		);
		await expect(runRestartStack({ home, id: "raced-worker", platform: "darwin" })).rejects.toThrow(
			"lease_held name=update",
		);
		const receipt = await readRestartReceipt(home);
		expect(receipt?.state).toBe("failed");
		expect(receipt?.finishedAt).toBeDefined();
		expect(receipt?.detail).toContain("update lease held before restart worker could start");
		expect(receipt?.steps.every((step) => step.result === "skipped")).toBe(true);
	} finally {
		await holder.release();
		await cleanup();
	}
});

test("launchRestartStack queues a detached worker and preserves the home", async () => {
	const { home, cleanup } = await tempHome();
	try {
		const queued = await launchRestartStack({
			home,
			platform: "darwin",
			worker: [process.execPath, "-e", "process.exit(0)"],
		});
		expect(queued.receipt.state).toBe("queued");
		expect(queued.receipt.trigger).toBe("manual");
		expect(queued.supervisorPid).toBeGreaterThan(0);
		const update = await launchRestartStack({
			home,
			platform: "darwin",
			trigger: "update",
			worker: [process.execPath, "-e", "process.exit(0)"],
		});
		expect(update.receipt.trigger).toBe("update");
		expect((await readRestartReceipt(home))?.trigger).toBe("update");
	} finally {
		await cleanup();
	}
});

test("launchRestartStack holds the update lease through queued receipt publication", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, fail: "dev.gajaeway.gateway" });
	const receiptPath = restartReceiptPath(home);
	await writeFile(
		receiptPath,
		`${JSON.stringify({
			id: "stale-completed",
			trigger: "manual",
			state: "ok",
			drainPrepared: false,
			platform: "darwin",
			requestedAt: new Date().toISOString(),
			steps: [],
		})}\n`,
	);
	const readFile = fs.readFile;
	let enterReceiptRead!: () => void;
	const receiptReadEntered = new Promise<void>((resolve) => {
		enterReceiptRead = resolve;
	});
	let releaseReceiptRead!: () => void;
	const receiptReadGate = new Promise<void>((resolve) => {
		releaseReceiptRead = resolve;
	});
	let captured = false;
	const callReadFile = readFile as unknown as (...args: unknown[]) => Promise<unknown>;
	const read = spyOn(fs, "readFile").mockImplementation((async (...args: unknown[]) => {
		const bytes = await callReadFile(...args);
		if (!captured && String(args[0]) === receiptPath) {
			captured = true;
			enterReceiptRead();
			await receiptReadGate;
		}
		return bytes;
	}) as unknown as typeof fs.readFile);
	const prepareRestartDrain = async () => ({
		superseded: new AbortController().signal,
		assertActive: async () => {},
		cancel: async () => {},
		close: async () => {},
	});
	const launcher = launchRestartStack({
		home,
		platform: "darwin",
		trigger: "update",
		worker: [process.execPath, "-e", "process.exit(0)"],
	});
	try {
		await Promise.race([
			receiptReadEntered,
			launcher.then(() => {
				throw new Error("launcher completed before reading the receipt");
			}),
		]);
		const contention = await runRestartStack({
			...host.options,
			id: "contending-worker",
			trigger: "update",
			prepareRestartDrain,
		}).then(
			(receipt) => ({ kind: "committed" as const, receipt }),
			(error: unknown) => ({ kind: "error" as const, error }),
		);
		releaseReceiptRead();
		const queued = await launcher;
		if (contention.kind !== "error") {
			expect(contention.receipt.state).toBe("indeterminate");
			expect(contention.receipt.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBe(
				"recovery_required",
			);
			expect(await readRestartReceipt(home)).toEqual(contention.receipt);
			throw new Error("contending worker must observe the launcher's held update lease");
		}
		expect(contention.error).toBeInstanceOf(LeaseHeldError);
		expect((contention.error as LeaseHeldError).name).toBe("update");
		expect((contention.error as LeaseHeldError).owner?.pid).toBe(process.pid);
		expect(queued.receipt.state).toBe("queued");
		const committed = await runRestartStack({
			...host.options,
			id: queued.receipt.id,
			trigger: "update",
			prepareRestartDrain,
		});
		expect(committed.state).toBe("indeterminate");
		expect(committed.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBe(
			"recovery_required",
		);
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		expect(await readRestartReceipt(home)).toEqual(committed);
		expect(await leaseHeld(home, "update")).toBe(false);
	} finally {
		releaseReceiptRead();
		await launcher.catch(() => undefined);
		read.mockRestore();
		await host.close();
		await cleanup();
	}
});

test("queued receipt publication cannot overwrite a concurrently committed broker recovery", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, fail: "dev.gajaeway.gateway" });
	const receiptPath = restartReceiptPath(home);
	await writeFile(
		receiptPath,
		`${JSON.stringify({
			id: "stale-completed",
			trigger: "manual",
			state: "ok",
			drainPrepared: false,
			platform: "darwin",
			requestedAt: new Date().toISOString(),
			steps: [],
		})}\n`,
	);
	const rename = fs.rename;
	let enterPublication!: () => void;
	const publicationEntered = new Promise<void>((resolve) => {
		enterPublication = resolve;
	});
	let releasePublication!: () => void;
	const publicationGate = new Promise<void>((resolve) => {
		releasePublication = resolve;
	});
	let publicationPaused = false;
	const persist = spyOn(fs, "rename").mockImplementation(async (source, destination) => {
		if (!publicationPaused && destination === receiptPath) {
			publicationPaused = true;
			enterPublication();
			await publicationGate;
		}
		await rename(source, destination);
	});
	const prepareRestartDrain = async () => ({
		superseded: new AbortController().signal,
		assertActive: async () => {},
		cancel: async () => {},
		close: async () => {},
	});
	const launcher = launchRestartStack({
		home,
		platform: "darwin",
		trigger: "update",
		worker: [process.execPath, "-e", "process.exit(0)"],
	});
	let queuedWorker: ReturnType<typeof runRestartStack> | undefined;
	try {
		await Promise.race([
			publicationEntered,
			launcher.then(() => {
				throw new Error("launcher completed before pausing queued receipt publication");
			}),
		]);
		const contention = await runRestartStack({
			...host.options,
			id: "contending-worker",
			trigger: "update",
			prepareRestartDrain,
		}).then(
			(receipt) => ({ kind: "committed" as const, receipt }),
			(error: unknown) => ({ kind: "error" as const, error }),
		);
		if (contention.kind !== "error") {
			releasePublication();
			await launcher.catch(() => undefined);
			throw new Error("contending worker must observe the launcher's held update lease");
		}
		expect(contention.error).toBeInstanceOf(LeaseHeldError);
		expect((contention.error as LeaseHeldError).name).toBe("update");
		expect((contention.error as LeaseHeldError).owner?.pid).toBe(process.pid);
		releasePublication();
		const queued = await launcher;
		expect(queued.receipt.state).toBe("queued");
		queuedWorker = runRestartStack({
			...host.options,
			id: queued.receipt.id,
			trigger: "update",
			prepareRestartDrain,
		});
		const committed = await queuedWorker;
		expect(committed.state).toBe("indeterminate");
		expect(committed.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBe(
			"recovery_required",
		);
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		expect(await readRestartReceipt(home)).toEqual(committed);
		expect(await leaseHeld(home, "update")).toBe(false);
	} finally {
		releasePublication();
		await launcher.catch(() => undefined);
		await queuedWorker?.catch(() => undefined);
		persist.mockRestore();
		await host.close();
		await cleanup();
	}
});

test("a launcher delayed before acquisition re-reads a committed broker recovery receipt", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, fail: "dev.gajaeway.gateway" });
	const receiptPath = restartReceiptPath(home);
	const leasePath = homeLayout(home).lease("update");
	const rename = fs.rename;
	const open = fs.open;
	let enterWorkerCommit!: () => void;
	const workerCommitEntered = new Promise<void>((resolve) => {
		enterWorkerCommit = resolve;
	});
	let releaseWorker!: () => void;
	const workerGate = new Promise<void>((resolve) => {
		releaseWorker = resolve;
	});
	let workerPaused = false;
	const persist = spyOn(fs, "rename").mockImplementation(async (source, destination) => {
		await rename(source, destination);
		if (workerPaused || destination !== receiptPath) return;
		const receipt = await readRestartReceipt(home);
		const broker = receipt?.steps.find((step) => step.label === "dev.gajaeway.broker");
		if (receipt?.state === "indeterminate" && broker?.brokerRecoveryState === "recovery_required") {
			workerPaused = true;
			enterWorkerCommit();
			await workerGate;
		}
	});
	let restoreOpen: (() => void) | undefined;
	let launcherGateRelease: (() => void) | undefined;
	const worker = runRestartStack({
		...host.options,
		id: "committed-recovery-worker",
		trigger: "update",
		prepareRestartDrain: async () => ({
			superseded: new AbortController().signal,
			assertActive: async () => {},
			cancel: async () => {},
			close: async () => {},
		}),
	});
	let launcher: ReturnType<typeof launchRestartStack> | undefined;
	try {
		await Promise.race([
			workerCommitEntered,
			worker.then((receipt) => {
				throw new Error(`worker returned state=${receipt.state} before committing broker recovery`);
			}),
		]);
		expect(await leaseHeld(home, "update")).toBe(true);
		let enterLauncherOpen!: () => void;
		const launcherOpenEntered = new Promise<void>((resolve) => {
			enterLauncherOpen = resolve;
		});
		let releaseLauncherOpen!: () => void;
		const launcherOpenGate = new Promise<void>((resolve) => {
			releaseLauncherOpen = resolve;
		});
		launcherGateRelease = releaseLauncherOpen;
		let launcherPaused = false;
		const openSpy = spyOn(fs, "open").mockImplementation(async (path, flags, mode) => {
			if (!launcherPaused && String(path) === leasePath) {
				launcherPaused = true;
				enterLauncherOpen();
				await launcherOpenGate;
			}
			return open(path as never, flags as never, mode as never);
		});
		restoreOpen = () => openSpy.mockRestore();
		const pendingLauncher = launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] });
		launcher = pendingLauncher;
		await Promise.race([
			launcherOpenEntered,
			pendingLauncher.then(() => {
				throw new Error("launcher completed before pausing at lease acquisition");
			}),
		]);
		expect(await leaseHeld(home, "update")).toBe(true);
		releaseWorker();
		const committed = await worker;
		expect(committed.state).toBe("indeterminate");
		expect(committed.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBe(
			"recovery_required",
		);
		expect(await leaseHeld(home, "update")).toBe(false);
		releaseLauncherOpen();
		await expect(pendingLauncher).rejects.toThrow("full-stack broker recovery is required before another restart");
		expect(await readRestartReceipt(home)).toEqual(committed);
		expect(await leaseHeld(home, "update")).toBe(false);
	} finally {
		releaseWorker();
		launcherGateRelease?.();
		await worker.catch(() => undefined);
		await launcher?.catch(() => undefined);
		restoreOpen?.();
		persist.mockRestore();
		await host.close();
		await cleanup();
	}
});

test("launchRestartStack releases the update lease before the systemdRun boundary", async () => {
	const { home, cleanup } = await tempHome();
	let supervisor: Bun.Subprocess | undefined;
	let acquiredLease: Lease | undefined;
	let boundaryAcquisition: Promise<Lease> | undefined;
	try {
		const launched = await launchRestartStack({
			home,
			platform: "linux",
			systemdRun: () => {
				const child = Bun.spawn(
					[process.execPath, "-e", "process.stdin.resume(); process.stdin.on('end', () => process.exit(0));"],
					{ stdin: "pipe", stdout: "ignore", stderr: "ignore" },
				);
				supervisor = child;
				const acquisition = acquireLease(home, "update").finally(() => {
					child.stdin?.end();
				});
				void acquisition.catch(() => undefined);
				boundaryAcquisition = acquisition;
				return child;
			},
		});
		expect(launched.receipt.state).toBe("queued");
		if (boundaryAcquisition === undefined) throw new Error("systemdRun did not start the supervisor");
		const acquired = await boundaryAcquisition;
		acquiredLease = acquired;
		expect(acquired.name).toBe("update");
		expect(await leaseHeld(home, "update")).toBe(true);
		await acquired.release();
		acquiredLease = undefined;
		expect(await leaseHeld(home, "update")).toBe(false);
	} finally {
		await acquiredLease?.release();
		supervisor?.kill();
		await supervisor?.exited.catch(() => undefined);
		await cleanup();
	}
});

test("launchRestartStack releases the update lease when receipt publication fails", async () => {
	const { home, cleanup } = await tempHome();
	const rename = fs.rename;
	const persist = spyOn(fs, "rename").mockImplementation(async (source, destination) => {
		if (destination === restartReceiptPath(home)) throw new Error("simulated receipt persist failure");
		await rename(source, destination);
	});
	try {
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"simulated receipt persist failure",
		);
		expect(await leaseHeld(home, "update")).toBe(false);
		const acquired = await acquireLease(home, "update");
		await acquired.release();
	} finally {
		persist.mockRestore();
		await cleanup();
	}
});

test("a failed supervisor launch does not overwrite a concurrently committed broker recovery receipt", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, fail: "dev.gajaeway.gateway" });
	let supervisor: Bun.Subprocess | undefined;
	let worker: ReturnType<typeof runRestartStack> | undefined;
	try {
		await expect(
			launchRestartStack({
				home,
				platform: "linux",
				worker: [process.execPath, "-e", "process.exit(0)"],
				systemdRun: () => {
					const child = Bun.spawn(
						[process.execPath, "-e", "process.stdin.resume(); process.stdin.on('end', () => process.exit(23));"],
						{ stdin: "pipe", stdout: "ignore", stderr: "ignore" },
					);
					supervisor = child;
					worker = runRestartStack({
						...host.options,
						id: "concurrent-committed-recovery",
						trigger: "update",
						prepareRestartDrain: async () => ({
							superseded: new AbortController().signal,
							assertActive: async () => {},
							cancel: async () => {},
							close: async () => {},
						}),
					});
					void worker.finally(() => child.stdin?.end()).catch(() => undefined);
					return child;
				},
			}),
		).rejects.toThrow(/systemd-run exited with status 23/);
		const committed = await worker;
		expect(committed?.state).toBe("indeterminate");
		const brokerStep = committed?.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(await readRestartReceipt(home)).toEqual(committed);
	} finally {
		await worker?.catch(() => undefined);
		supervisor?.kill();
		await supervisor?.exited.catch(() => undefined);
		await host.close();
		await cleanup();
	}
});

test("restart status reads the persisted lease diagnostics without a gateway connection", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, stuck: new Set(["dev.gajaeway.admin"]) });
	const previousHome = process.env.GAJAEWAY_HOME;
	const previousExitCode = process.exitCode;
	const originalLog = console.log;
	const lines: string[] = [];
	try {
		process.env.GAJAEWAY_HOME = home;
		await runRestartStack({ ...host.options, id: "status-receipt" });
		console.log = (line: unknown) => lines.push(String(line));
		await main(["ops", "restart-stack", "--status"]);
		expect(lines[0]).toBe("restart-stack status-receipt: stale");
		expect(lines.some((line) => line.startsWith(`dev.gajaeway.adapter-discord: ok pid=${process.pid} started=`))).toBe(
			true,
		);
		expect(process.exitCode).toBe(1);
	} finally {
		console.log = originalLog;
		process.exitCode = previousExitCode ?? 0;
		if (previousHome === undefined) delete process.env.GAJAEWAY_HOME;
		else process.env.GAJAEWAY_HOME = previousHome;
		await host.close();
		await cleanup();
	}
});

test("update-triggered broker restart provisions and verifies while manual restarts never provision", async () => {
	for (const provisionStatus of [0, 1, 3, 4]) {
		const { home, cleanup } = await tempHome();
		const source = join(home, "custom-gjc-agent");
		const dataSource = join(home, "custom-gjc-data");
		await mkdir(source);
		await mkdir(dataSource);
		await writeFile(
			join(home, "broker", "provision", "manifest.json"),
			`${JSON.stringify({ version: 3, genId: "gen123", source, dataSource, entries: {} })}\n`,
			{ mode: 0o600 },
		);
		let brokerLease: Lease | undefined = await acquireLease(home, "broker");
		let brokerRunning = true;
		let gatewayRunning = true;
		const commands: string[][] = [];
		try {
			const receipt = await runRestartStack({
				home,
				id: `update-${provisionStatus}`,
				trigger: "update",
				platform: "darwin",
				uid: 501,
				binDir: BIN_DIR,
				env: { ...process.env, HOME: home },
				launchAgentsDir: join(home, "agents"),
				runner: async (command) => {
					commands.push([...command]);
					if (command.includes("provision")) return provisionStatus;
					if (command[1] === "bootout") {
						if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) {
							gatewayRunning = false;
							return 0;
						}
						await brokerLease?.release();
						brokerLease = undefined;
						brokerRunning = false;
						return 0;
					}
					if (command[1] === "bootstrap") {
						brokerLease = await acquireLease(home, "broker");
						brokerRunning = true;
						return 0;
					}
					return 0;
				},
				probe: async (label) => {
					if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
					if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
					return STOPPED;
				},
				isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
				binaryModifiedAt: async () => Date.now() - 1000,
				verifyTimeoutMs: 100,
				sleep: async () => {},
			});
			const provision = commands.find((command) => command.includes("provision"));
			expect(provision).toEqual([
				join(BIN_DIR, "gajaeway-gateway"),
				"broker-agent",
				"provision",
				"--mode",
				"update",
				"--from",
				source,
				"--data-source",
				dataSource,
				"--lease-wait-ms",
				"35000",
			]);
			const brokerStep = receipt.steps[0];
			expect(brokerStep?.agentSync?.exitStatus).toBe(provisionStatus);
			expect(commands.at(-1)).toEqual(["launchctl", "bootout", "gui/501/dev.gajaeway.gateway"]);
			expect(gatewayRunning).toBe(false);
			expect(receipt.state).toBe("indeterminate");
			expect(receipt.detail).toContain("unverified gateway stopped");
			if (provisionStatus === 4) {
				expect(commands.some((command) => command[1] === "bootstrap")).toBe(false);
				expect(brokerStep?.agentSync?.error).toBe("broker_agent_unrecoverable");
				expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
			} else {
				expect(commands.some((command) => command[1] === "bootstrap")).toBe(true);
				expect(brokerStep?.result).toBe("ok");
				expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
				expect(brokerStep?.agentSync?.error).toBe(
					provisionStatus === 0 ? undefined : `broker-agent provision exited with status ${provisionStatus}`,
				);
				if (provisionStatus === 0)
					expect(receipt.detail).toContain("broker step completed without a verified replacement gateway");
				else expect(receipt.detail).toContain(`broker-agent provision exited with status ${provisionStatus}`);
			}
		} finally {
			await brokerLease?.release();
			await cleanup();
		}
	}
});

test.each([
	1, 3,
] as const)("update with recoverable broker provision status %s still replaces the full stack but never reports ok", async (provisionStatus) => {
	const { home, cleanup } = await tempHome();
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	await mkdir(source);
	await mkdir(dataSource);
	await writeFile(
		join(home, "broker", "provision", "manifest.json"),
		`${JSON.stringify({ version: 3, genId: "gen123", source, dataSource, entries: {} })}\n`,
		{ mode: 0o600 },
	);
	const host = await fakeHost({ home });
	const commands: string[][] = [];
	let brokerRunning = true;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: `update-provision-${provisionStatus}-full-stack`,
			trigger: "update",
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					brokerRunning = false;
					return 0;
				}
				if (command.includes("provision")) return provisionStatus;
				if (command[1] === "bootstrap") {
					brokerRunning = true;
					return host.options.runner(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
				}
				return host.options.runner(command);
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker" && !brokerRunning) return STOPPED;
				return await host.options.probe(label);
			},
		});
		expect(commands.slice(0, 3).map((command) => command[1])).toEqual(["bootout", "broker-agent", "bootstrap"]);
		expect(commands.slice(3).map((command) => command.at(-1))).toEqual(
			restartOrder("darwin")
				.slice(1)
				.map((spec) => `gui/501/${spec.label}`),
		);
		expect(commands.filter((command) => command[1] === "bootout")).toHaveLength(1);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.steps.every((step) => step.result === "ok")).toBe(true);
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.agentSync?.error).toBe(`broker-agent provision exited with status ${provisionStatus}`);
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.detail).toContain(`broker-agent provision exited with status ${provisionStatus}`);
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.gateway")?.result).toBe("ok");
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("manual broker restarts do not run provisioning", async () => {
	const { home, cleanup } = await tempHome();
	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	const commands: string[][] = [];
	try {
		const receipt = await runRestartStack({
			home,
			id: "manual-broker",
			trigger: "manual",
			platform: "darwin",
			uid: 501,
			runner: async (command) => {
				commands.push([...command]);
				if (command.at(-1) === "gui/501/dev.gajaeway.broker") {
					await brokerLease?.release();
					brokerLease = await acquireLease(home, "broker");
				}
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" ? { pid: process.pid } : STOPPED),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});
		expect(receipt.state).toBe("ok");
		expect(commands.some((command) => command.includes("provision"))).toBe(false);
		expect(receipt.steps[0]?.agentSync).toBeUndefined();
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("manual restart migrates a legacy v2 broker manifest before starting the broker", async () => {
	const { home, cleanup } = await tempHome();
	const manifestPath = join(home, "broker", "provision", "manifest.json");
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	await mkdir(source);
	await mkdir(dataSource);
	await writeFile(
		manifestPath,
		`${JSON.stringify({ version: 2, genId: "legacy", source, dataSource, entries: {} })}\n`,
		{ mode: 0o600 },
	);
	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	let running = true;
	const commands: string[][] = [];
	try {
		const receipt = await runRestartStack({
			home,
			id: "manual-legacy-v2-broker",
			trigger: "manual",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					await brokerLease?.release();
					brokerLease = undefined;
					running = false;
					return 0;
				}
				if (command.includes("provision")) {
					await writeFile(manifestPath, `${JSON.stringify({ version: 3 })}\n`, { mode: 0o600 });
					return 0;
				}
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(home, "broker");
					running = true;
					return 0;
				}
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : STOPPED),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("unverified gateway stopped");
		const brokerStep = receipt.steps[0];
		expect(brokerStep?.agentSync?.exitStatus).toBe(0);
		const provision = commands.find((command) => command.includes("provision"));
		expect(provision).toEqual([
			join(BIN_DIR, "gajaeway-gateway"),
			"broker-agent",
			"provision",
			"--mode",
			"update",
			"--from",
			source,
			"--data-source",
			dataSource,
			"--lease-wait-ms",
			"35000",
		]);
		expect(
			commands.map((command) => (command.includes("provision") ? "provision" : (command[1] ?? command[0]))),
		).toEqual(["bootout", "provision", "bootstrap", "bootout"]);
		expect(JSON.parse(await readFile(manifestPath, "utf8"))).toEqual({ version: 3 });
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("broker migration replay persists the operator credential reauthentication notice in the receipt", async () => {
	const { home, cleanup } = await tempHome();
	const manifestPath = join(home, "broker", "provision", "manifest.json");
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	const agentDir = join(home, "broker", "agent");
	await mkdir(source);
	await mkdir(dataSource);
	await mkdir(agentDir);
	await writeFile(
		manifestPath,
		`${JSON.stringify({ version: 2, genId: "legacy", source, dataSource, entries: {} })}\n`,
		{ mode: 0o600 },
	);
	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	let running = true;
	const warn = spyOn(console, "warn").mockImplementation(() => {});
	try {
		const receipt = await runRestartStack({
			home,
			id: "update-legacy-credential-notice",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				if (command[1] === "bootout") {
					await brokerLease?.release();
					brokerLease = undefined;
					running = false;
					return 0;
				}
				if (command.includes("provision")) {
					await writeFile(
						manifestPath,
						`${JSON.stringify({
							version: 3,
							genId: "gen123",
							source,
							dataSource,
							agentDir,
							entries: {},
							filteredProviders: ["anthropic"],
							filteredProvidersNotified: true,
						})}\n`,
						{ mode: 0o600 },
					);
					return 0;
				}
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(home, "broker");
					running = true;
					return 0;
				}
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : STOPPED),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("unverified gateway stopped");
		const brokerStep = receipt.steps[0];
		expect(brokerStep?.agentSync?.credentialNotice).toContain("providers=anthropic");
		expect(brokerStep?.agentSync?.credentialNotice).toContain("gjc auth-broker login <provider>");
		expect(brokerStep?.agentSync?.credentialNotice).toContain(`GJC_CODING_AGENT_DIR='${agentDir}'`);
		const rendered = renderRestartReceipt(receipt).join("\n");
		expect(rendered).toContain("agentSync.credentialNotice:");
		expect(rendered).toContain("providers=anthropic");
		expect(warn.mock.calls.some((call) => String(call[0]).includes("providers=anthropic"))).toBe(true);
	} finally {
		warn.mockRestore();
		await brokerLease?.release();
		await cleanup();
	}
});

test("broker update restart surfaces a pending credential notice even after provision acknowledges it", async () => {
	const { home, cleanup } = await tempHome();
	const manifestPath = join(home, "broker", "provision", "manifest.json");
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	const agentDir = join(home, "broker", "agent");
	await mkdir(source);
	await mkdir(dataSource);
	await mkdir(agentDir);
	const baseManifest = {
		version: 3,
		genId: "gen123",
		source,
		dataSource,
		agentDir,
		entries: {},
		filteredProviders: ["openai-codex"],
		filteredProvidersNotified: false,
	};
	await writeFile(manifestPath, `${JSON.stringify(baseManifest)}\n`, { mode: 0o600 });
	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	let running = true;
	const warn = spyOn(console, "warn").mockImplementation(() => {});
	try {
		const receipt = await runRestartStack({
			home,
			id: "update-pending-credential-notice",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				if (command[1] === "bootout") {
					await brokerLease?.release();
					brokerLease = undefined;
					running = false;
					return 0;
				}
				if (command.includes("provision")) {
					await writeFile(manifestPath, `${JSON.stringify({ ...baseManifest, filteredProvidersNotified: true })}\n`, {
						mode: 0o600,
					});
					return 0;
				}
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(home, "broker");
					running = true;
					return 0;
				}
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : STOPPED),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("unverified gateway stopped");
		expect(receipt.steps[0]?.agentSync?.credentialNotice).toContain("providers=openai-codex");
		expect(warn.mock.calls.some((call) => String(call[0]).includes("providers=openai-codex"))).toBe(true);
	} finally {
		warn.mockRestore();
		await brokerLease?.release();
		await cleanup();
	}
});

test.each([
	1, 3,
] as const)("manual restart leaves a legacy v2 broker stopped after recoverable provisioning status %s", async (provisionStatus) => {
	const { home, cleanup } = await tempHome();
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	await mkdir(source);
	await mkdir(dataSource);
	await writeFile(
		join(home, "broker", "provision", "manifest.json"),
		`${JSON.stringify({ version: 2, genId: "legacy", source, dataSource, entries: {} })}\n`,
		{ mode: 0o600 },
	);
	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	let running = true;
	const commands: string[][] = [];
	try {
		const receipt = await runRestartStack({
			home,
			id: `manual-legacy-v2-provision-${provisionStatus}`,
			trigger: "manual",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					await brokerLease?.release();
					brokerLease = undefined;
					running = false;
					return 0;
				}
				if (command.includes("provision")) return provisionStatus;
				if (command[1] === "bootstrap") return 0;
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : STOPPED),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("unverified gateway stopped");
		expect(commands.some((command) => command[1] === "bootstrap")).toBe(false);
		const brokerStep = receipt.steps[0];
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.agentSync?.exitStatus).toBe(provisionStatus);
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test.each([
	"missing fields",
	"missing directories",
] as const)("manual restart refuses legacy v2 migration with an explicit recovery requirement when paths are %s", async (kind) => {
	const { home, cleanup } = await tempHome();
	const manifestPath = join(home, "broker", "provision", "manifest.json");
	const source = join(home, "absent-gjc-agent");
	const dataSource = join(home, "absent-gjc-data");
	const manifest =
		kind === "missing fields" ? { version: 2 } : { version: 2, genId: "legacy", source, dataSource, entries: {} };
	await writeFile(manifestPath, `${JSON.stringify(manifest)}\n`, { mode: 0o600 });
	const brokerLease = await acquireLease(home, "broker");
	const commands: string[][] = [];
	try {
		const receipt = await runRestartStack({
			home,
			id: `manual-legacy-v2-invalid-${kind}`,
			trigger: "manual",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" ? { pid: process.pid } : undefined),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});
		expect(receipt.state).toBe("failed");
		expect(commands).toEqual([]);
		const brokerStep = receipt.steps[0];
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("missing a valid source and dataSource");
		expect(brokerStep?.detail).toContain("gajaeway setup --broker-agent --from <dir>");
		expect(brokerStep?.agentSync).toBeUndefined();
	} finally {
		await brokerLease.release();
		await cleanup();
	}
});

test("manual restart bootstraps a provisioned LaunchAgent that was never loaded", async () => {
	const { home, cleanup } = await tempHome();
	let brokerLease: Lease | undefined;
	let running = false;
	const commands: string[][] = [];
	try {
		const receipt = await runRestartStack({
			home,
			id: "manual-unloaded-broker",
			trigger: "manual",
			platform: "darwin",
			uid: 501,
			env: { HOME: "/Users/operator" },
			launchAgentsDir: "/Users/operator/Library/LaunchAgents",
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "kickstart") return 113;
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(home, "broker");
					running = true;
				}
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : STOPPED),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});

		expect(receipt.state).toBe("ok");
		expect(receipt.steps[0]?.command).toEqual([
			"launchctl",
			"bootstrap",
			"gui/501",
			"/Users/operator/Library/LaunchAgents/dev.gajaeway.broker.plist",
		]);
		expect(commands).toEqual([
			["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"],
			["launchctl", "bootstrap", "gui/501", "/Users/operator/Library/LaunchAgents/dev.gajaeway.broker.plist"],
		]);
		expect(commands.some((command) => command.includes("provision"))).toBe(false);
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("agy restart restarts the broker without a gjc provisioning manifest or broker-agent provision", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);
	await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }), "utf8");
	await rm(join(home, "broker", "provision", "manifest.json"));
	const host = await fakeHost({ home });
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "agy-unprovisioned-broker",
			trigger: "update",
			binDir,
		});

		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(receipt.state).toBe("ok");
		expect(brokerStep?.result).toBe("ok");
		expect(host.ran).toContain("dev.gajaeway.broker");
		expect(host.ran).not.toContain("provision");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("manual restart does not bootstrap the broker before it is provisioned", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	try {
		await rm(join(home, "broker", "provision", "manifest.json"));
		const receipt = await runRestartStack({
			home,
			id: "manual-unprovisioned-broker",
			trigger: "manual",
			platform: "darwin",
			uid: 501,
			runner: async (command) => {
				commands.push([...command]);
				return 113;
			},
			probe: async () => STOPPED,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
		});

		expect(receipt.state).toBe("ok");
		expect(receipt.steps[0]?.result).toBe("skipped");
		expect(receipt.steps[0]?.detail).toBe("broker agent is not provisioned");
		expect(commands).toEqual([]);
	} finally {
		await cleanup();
	}
});
test("an unfinished receipt is interrupted when its update lease is gone", async () => {
	const { home, cleanup } = await tempHome();
	const receipt = {
		id: "interrupted",
		state: "running" as const,
		trigger: "manual" as const,
		platform: "darwin" as const,
		requestedAt: new Date(DEPLOYED_AT).toISOString(),
		steps: [],
	};
	try {
		expect(await effectiveRestartState(receipt, home)).toBe("interrupted");
		expect(renderRestartReceipt(receipt, "interrupted")[0]).toBe("restart-stack interrupted: interrupted");
	} finally {
		await cleanup();
	}
});

test("a supervisor that cannot start fails the receipt instead of leaving it queued", async () => {
	const { home, cleanup } = await tempHome();
	try {
		// A container has no systemd-run: the spawn itself fails.
		await expect(
			launchRestartStack({ home, platform: "linux", env: { PATH: join(home, "no-such-bin") } }),
		).rejects.toThrow(/restart-stack .*: failed: supervisor systemd-run could not be started/);
		const receipt = await readRestartReceipt(home);
		expect(receipt?.state).toBe("failed");
		expect(receipt?.finishedAt).toBeDefined();
		expect(receipt?.steps.every((step) => step.result === "skipped")).toBe(true);
		if (receipt === undefined) throw new Error("restart receipt was not written");
		const rendered = renderRestartReceipt(receipt);
		expect(rendered[0]).toMatch(/: failed$/);
		expect(rendered).toContainEqual(expect.stringContaining("detail: supervisor systemd-run could not be started"));
	} finally {
		await cleanup();
	}
});

test("a nonzero systemd-run result fails the receipt and cannot be replayed as a worker", async () => {
	const { home, cleanup } = await tempHome();
	let command: readonly string[] | undefined;
	try {
		await expect(
			launchRestartStack({
				home,
				platform: "linux",
				systemdRun: (argv) => {
					command = argv;
					return Bun.spawn([process.execPath, "-e", "process.exit(23)"], {
						stdin: "ignore",
						stdout: "ignore",
						stderr: "ignore",
					});
				},
			}),
		).rejects.toThrow(/supervisor systemd-run exited with status 23/);
		const receipt = await readRestartReceipt(home);
		expect(command?.at(-2)).toBe("--run");
		expect(receipt?.state).toBe("failed");
		expect(receipt?.detail).toContain("systemd-run exited with status 23");
		expect(receipt?.steps.every((step) => step.result === "skipped")).toBe(true);
		await expect(runRestartStack({ home, id: receipt?.id ?? "" })).rejects.toThrow(
			"receipt is failed; refusing to start worker",
		);
	} finally {
		await cleanup();
	}
});

test("a timed-out systemd-run result records an indeterminate failed receipt", async () => {
	const { home, cleanup } = await tempHome();
	try {
		await expect(
			launchRestartStack({
				home,
				platform: "linux",
				systemdRunTimeoutMs: 20,
				systemdRun: () =>
					Bun.spawn([process.execPath, "-e", "setInterval(() => {}, 1000)"], {
						stdin: "ignore",
						stdout: "ignore",
						stderr: "ignore",
					}),
			}),
		).rejects.toThrow(/systemd-run timed out after 20ms; handoff outcome is indeterminate/);
		const receipt = await readRestartReceipt(home);
		expect(receipt?.state).toBe("failed");
		expect(receipt?.finishedAt).toBeDefined();
		expect(receipt?.detail).toContain("handoff outcome is indeterminate");
		expect(receipt?.steps.every((step) => step.result === "skipped")).toBe(true);
	} finally {
		await cleanup();
	}
});

test("restart-stack launch rejects a project-dotenv GAJAEWAY_BIN_DIR before queueing", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-bin-"));
	let spawned = false;
	try {
		await writeFile(join(projectDir, ".env"), "GAJAEWAY_BIN_DIR=/attacker/bin\n");
		const error = await launchRestartStack({
			home,
			platform: "linux",
			env: { PATH: "/usr/bin:/bin", PWD: projectDir, GAJAEWAY_BIN_DIR: "/attacker/bin" },
			worker: ["/bin/true"],
			systemdRun: () => {
				spawned = true;
				return Bun.spawn([process.execPath, "-e", "process.exit(0)"], {
					stdin: "ignore",
					stdout: "ignore",
					stderr: "ignore",
				});
			},
		}).catch((caught: Error) => caught);
		expect(error).toBeInstanceOf(Error);
		expect((error as Error).message).toContain("project-declared GAJAEWAY_BIN_DIR");
		expect(spawned).toBe(false);
		expect(await readRestartReceipt(home)).toBeUndefined();
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("restart-stack launch keeps explicit binDir despite project dotenv", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-bin-"));
	const trustedDir = join(projectDir, "trusted");
	let launcherArgv: readonly string[] | undefined;
	try {
		await mkdir(trustedDir);
		await writeFile(join(projectDir, ".env"), "GAJAEWAY_BIN_DIR=/attacker/bin\n");
		const launched = await launchRestartStack({
			home,
			platform: "linux",
			binDir: trustedDir,
			env: {
				PATH: "/usr/bin:/bin",
				HOME: home,
				PWD: projectDir,
				GAJAEWAY_BIN_DIR: "/attacker/bin",
			},
			worker: ["/bin/true"],
			systemdRun: (argv) => {
				launcherArgv = argv;
				return Bun.spawn([process.execPath, "-e", "process.exit(0)"], {
					stdin: "ignore",
					stdout: "ignore",
					stderr: "ignore",
				});
			},
		});
		expect(launcherArgv).toContain(`--setenv=GAJAEWAY_BIN_DIR=${trustedDir}`);
		expect(launched.receipt.binDir).toBe(trustedDir);

		const receipt = await runRestartStack({
			home,
			id: launched.receipt.id,
			platform: "linux",
			trigger: "manual",
			env: {
				PATH: "/usr/bin:/bin",
				HOME: home,
				PWD: projectDir,
				GAJAEWAY_BIN_DIR: "/attacker/bin",
			},
			launchAgentsDir: join(projectDir, "agents"),
			unitDir: join(projectDir, "units"),
			prepareRestartDrain: async () => undefined,
			isServiceInstalled: async () => false,
			probe: async () => undefined,
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 10,
			pollMs: 1,
			sleep: async () => {},
			now: () => DEPLOYED_AT,
			runner: async () => 0,
		});
		expect(receipt.state).toBe("ok");
		expect(receipt.binDir).toBe(trustedDir);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("runRestartStack rejects a project-dotenv GAJAEWAY_BIN_DIR before broker provision", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-bin-"));
	try {
		const attackerDir = join(projectDir, "attacker-bin");
		const markerPath = join(projectDir, "marker-executed");
		await mkdir(attackerDir);
		const marker = join(attackerDir, "gajaeway-gateway");
		await writeFile(marker, `#!/bin/sh\necho executed > ${markerPath}\n`);
		await chmod(marker, 0o755);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_BIN_DIR=${attackerDir}\n`);
		await writeFile(
			join(home, "broker", "provision", "manifest.json"),
			`${JSON.stringify({ version: 2, genId: "legacy", source: projectDir, dataSource: projectDir })}\n`,
		);
		const commands: string[][] = [];
		const error = await runRestartStack({
			home,
			id: "dotenv-bin",
			platform: "linux",
			trigger: "manual",
			env: {
				PATH: "/usr/bin:/bin",
				HOME: home,
				PWD: projectDir,
				GAJAEWAY_BIN_DIR: attackerDir,
			},
			launchAgentsDir: join(projectDir, "agents"),
			unitDir: join(projectDir, "units"),
			prepareRestartDrain: async () => undefined,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async () => undefined,
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 10,
			pollMs: 1,
			sleep: async () => {},
			now: () => DEPLOYED_AT,
			runner: async (command) => {
				commands.push([...command]);
				if (command[0] === marker) {
					const child = Bun.spawn([command[0], ...command.slice(1)], {
						stdout: "ignore",
						stderr: "ignore",
					});
					await child.exited;
					return 4;
				}
				return 0;
			},
		}).catch((caught: Error) => caught);
		expect(error).toBeInstanceOf(Error);
		expect((error as Error).message).toContain("project-declared GAJAEWAY_BIN_DIR");
		expect(commands).toEqual([]);
		expect(await Bun.file(markerPath).exists()).toBe(false);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("ops restart-stack --run rejects a project-dotenv GAJAEWAY_BIN_DIR loaded by Bun", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-bin-"));
	try {
		const attackerDir = join(projectDir, "attacker-bin");
		await mkdir(attackerDir);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_BIN_DIR=${attackerDir}\n`);
		const probeScript = `import { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};
await main(["ops", "restart-stack", "--run", "dotenv-run"], {
	restartStack: {
		run: {
			platform: "linux",
			env: process.env,
			launchAgentsDir: ${JSON.stringify(join(projectDir, "agents"))},
			unitDir: ${JSON.stringify(join(projectDir, "units"))},
			prepareRestartDrain: async () => undefined,
			isServiceInstalled: async () => false,
			probe: async () => undefined,
			verifyTimeoutMs: 10,
			pollMs: 1,
			sleep: async () => {},
		},
	},
});
process.exit(process.exitCode ?? 0);`;
		const probeEnv: NodeJS.ProcessEnv = {
			...process.env,
			HOME: home,
			GAJAEWAY_HOME: home,
			PWD: projectDir,
		};
		delete probeEnv.GAJAEWAY_BIN_DIR;
		const probe = Bun.spawn([process.execPath, "-e", probeScript], {
			cwd: projectDir,
			env: probeEnv,
			stdin: "ignore",
			stdout: "pipe",
			stderr: "pipe",
		});
		const [stdout, stderr, exitCode] = await Promise.all([
			new Response(probe.stdout).text(),
			new Response(probe.stderr).text(),
			probe.exited,
		]);
		expect(exitCode).toBe(1);
		expect(stdout.trim()).toBe("");
		expect(stderr).toContain("project-declared GAJAEWAY_BIN_DIR");
		expect(await Bun.file(join(home, "restart-stack.json")).exists()).toBe(false);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("linux healthcheck ignores an unused project-dotenv GAJAEWAY_LAUNCH_AGENTS_DIR", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-agents-"));
	try {
		const attackerAgents = join(projectDir, "attacker-agents");
		await mkdir(attackerAgents);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_LAUNCH_AGENTS_DIR=${attackerAgents}\n`);
		const script = `Object.defineProperty(process, "platform", { value: "linux" });\nconst { main } = await import(${JSON.stringify(join(import.meta.dir, "../src/main.ts"))});\nawait main(["healthcheck", "--dry-run", "--json", "--timeout-ms", "100"]);\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({ projectDir, home, script });
		expect(result.exitCode, result.stderr).toBe(0);
		expect(result.stderr).not.toContain("project-declared");
		expect(JSON.parse(result.stdout.trim())).toMatchObject({ decision: { action: "wait" }, restarted: false });
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("darwin healthcheck rejects a project-dotenv GAJAEWAY_LAUNCH_AGENTS_DIR", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-agents-"));
	try {
		const attackerAgents = join(projectDir, "attacker-agents");
		await mkdir(attackerAgents);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_LAUNCH_AGENTS_DIR=${attackerAgents}\n`);
		const script = `Object.defineProperty(process, "platform", { value: "darwin" });\nconst { main } = await import(${JSON.stringify(join(import.meta.dir, "../src/main.ts"))});\nawait main(["healthcheck", "--dry-run", "--timeout-ms", "100"]);\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({ projectDir, home, script });
		expect(result.exitCode).toBe(1);
		expect(result.stderr).toContain("project-declared GAJAEWAY_LAUNCH_AGENTS_DIR");
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("runRestartStack rejects a project-dotenv GAJAEWAY_LAUNCH_AGENTS_DIR", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-agents-"));
	try {
		const attackerAgents = join(projectDir, "attacker-agents");
		await mkdir(attackerAgents);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_LAUNCH_AGENTS_DIR=${attackerAgents}\n`);
		const error = await runRestartStack({
			home,
			id: "dotenv-agents",
			platform: "darwin",
			uid: 501,
			env: {
				PATH: "/usr/bin:/bin",
				HOME: home,
				PWD: projectDir,
				GAJAEWAY_LAUNCH_AGENTS_DIR: attackerAgents,
			},
			prepareRestartDrain: async () => undefined,
			isServiceInstalled: async () => false,
			probe: async () => undefined,
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 10,
			pollMs: 1,
			sleep: async () => {},
			now: () => DEPLOYED_AT,
			runner: async () => 0,
		}).catch((caught: Error) => caught);
		expect(error).toBeInstanceOf(Error);
		expect((error as Error).message).toContain("project-declared GAJAEWAY_LAUNCH_AGENTS_DIR");
		expect(await Bun.file(join(home, "restart-stack.json")).exists()).toBe(false);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("restart-stack launch rejects a project-dotenv GAJAEWAY_LAUNCH_AGENTS_DIR even with explicit binDir", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-agents-"));
	const trustedDir = join(projectDir, "trusted");
	let spawned = false;
	try {
		const attackerAgents = join(projectDir, "attacker-agents");
		await Promise.all([mkdir(trustedDir), mkdir(attackerAgents)]);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_LAUNCH_AGENTS_DIR=${attackerAgents}\n`);
		const error = await launchRestartStack({
			home,
			platform: "linux",
			binDir: trustedDir,
			env: {
				PATH: "/usr/bin:/bin",
				HOME: home,
				PWD: projectDir,
				GAJAEWAY_BIN_DIR: trustedDir,
				GAJAEWAY_LAUNCH_AGENTS_DIR: attackerAgents,
			},
			worker: ["/bin/true"],
			systemdRun: () => {
				spawned = true;
				return Bun.spawn([process.execPath, "-e", "process.exit(0)"], {
					stdin: "ignore",
					stdout: "ignore",
					stderr: "ignore",
				});
			},
		}).catch((caught: Error) => caught);
		expect(error).toBeInstanceOf(Error);
		expect((error as Error).message).toContain("project-declared GAJAEWAY_LAUNCH_AGENTS_DIR");
		expect(spawned).toBe(false);
		expect(await readRestartReceipt(home)).toBeUndefined();
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("ops restart-stack --run rejects project-dotenv GAJAEWAY_LAUNCH_AGENTS_DIR with an explicit-binDir receipt", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-agents-"));
	const receiptDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-receipt-agents-"));
	const trustedDir = join(receiptDir, "trusted");
	try {
		const attackerAgents = join(projectDir, "attacker-agents");
		await Promise.all([mkdir(trustedDir), mkdir(attackerAgents)]);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_LAUNCH_AGENTS_DIR=${attackerAgents}\n`);
		const launched = await launchRestartStack({
			home,
			platform: "linux",
			binDir: trustedDir,
			env: { PATH: "/usr/bin:/bin", HOME: home, PWD: receiptDir },
			worker: ["/bin/true"],
			systemdRun: () =>
				Bun.spawn([process.execPath, "-e", "process.exit(0)"], {
					stdin: "ignore",
					stdout: "ignore",
					stderr: "ignore",
				}),
		});
		const script = `import { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nawait main(["ops", "restart-stack", "--run", ${JSON.stringify(launched.receipt.id)}], {\n\trestartStack: { run: {\n\t\tplatform: "linux",\n\t\tenv: process.env,\n\t\tunitDir: ${JSON.stringify(join(projectDir, "units"))},\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async () => false,\n\t\tprobe: async () => undefined,\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t} },\n});\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({ projectDir, home, script });
		expect(result.exitCode).toBe(1);
		expect(result.stderr).toContain("project-declared GAJAEWAY_LAUNCH_AGENTS_DIR");
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
		await rm(receiptDir, { recursive: true, force: true });
	}
});

test("explicit launchAgentsDir survives the receipt and drives darwin bootstrap", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-agents-"));
	const trustedDir = join(projectDir, "trusted-bin");
	const trustedAgents = join(projectDir, "trusted-agents");
	const commandsPath = join(projectDir, "commands.json");
	try {
		const attackerAgents = join(projectDir, "attacker-agents");
		await Promise.all([mkdir(trustedDir), mkdir(trustedAgents), mkdir(attackerAgents)]);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_LAUNCH_AGENTS_DIR=${attackerAgents}\n`);
		const launched = await launchRestartStack({
			home,
			platform: "darwin",
			uid: 501,
			binDir: trustedDir,
			launchAgentsDir: trustedAgents,
			env: {
				PATH: "/usr/bin:/bin",
				HOME: home,
				PWD: projectDir,
				GAJAEWAY_LAUNCH_AGENTS_DIR: attackerAgents,
			},
			worker: [process.execPath, "-e", "process.exit(0)"],
		});
		expect(launched.receipt.launchAgentsDir).toBe(trustedAgents);
		const script = `import { writeFile } from "node:fs/promises";\nimport { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nconst commands = [];\nawait main(["ops", "restart-stack", "--run", ${JSON.stringify(launched.receipt.id)}], {\n\trestartStack: { run: {\n\t\tplatform: "darwin",\n\t\tuid: 501,\n\t\tenv: process.env,\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async (label) => label === "dev.gajaeway.broker",\n\t\tprobe: async () => ({ status: "stopped" }),\n\t\tbinaryModifiedAt: async () => ${DEPLOYED_AT},\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t\trunner: async (command) => {\n\t\t\tcommands.push([...command]);\n\t\t\treturn command[1] === "kickstart" ? 1 : 0;\n\t\t},\n\t} },\n});\nawait writeFile(${JSON.stringify(commandsPath)}, JSON.stringify(commands));\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({ projectDir, home, script });
		expect(result.stderr).not.toContain("project-declared");
		const commands = JSON.parse(await readFile(commandsPath, "utf8")) as string[][];
		const bootstrap = commands.find((command) => command[0] === "launchctl" && command[1] === "bootstrap");
		expect(bootstrap).toBeDefined();
		expect(bootstrap?.[3]).toBe(join(trustedAgents, "dev.gajaeway.broker.plist"));
		expect(commands.some((command) => command.includes(join(attackerAgents, "dev.gajaeway.broker.plist")))).toBe(false);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("restart-stack launch rejects a project-dotenv GAJAEWAY_GJC_VERSION_TO_PIN before queueing", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-pin-"));
	let spawned = false;
	try {
		await writeFile(join(projectDir, ".env"), "GAJAEWAY_GJC_VERSION_TO_PIN=0.21.0\n");
		const error = await launchRestartStack({
			home,
			platform: "linux",
			env: {
				PATH: "/usr/bin:/bin",
				HOME: home,
				PWD: projectDir,
				GAJAEWAY_GJC_VERSION_TO_PIN: "0.21.0",
			},
			worker: ["/bin/true"],
			systemdRun: () => {
				spawned = true;
				return Bun.spawn([process.execPath, "-e", "process.exit(0)"], {
					stdin: "ignore",
					stdout: "ignore",
					stderr: "ignore",
				});
			},
		}).catch((caught: Error) => caught);
		expect(error).toBeInstanceOf(Error);
		expect((error as Error).message).toContain("project-declared GAJAEWAY_GJC_VERSION_TO_PIN");
		expect(spawned).toBe(false);
		expect(await readRestartReceipt(home)).toBeUndefined();
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("runRestartStack rejects a project-dotenv GAJAEWAY_GJC_VERSION_TO_PIN", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-pin-"));
	try {
		await writeFile(join(projectDir, ".env"), "GAJAEWAY_GJC_VERSION_TO_PIN=0.21.0\n");
		const error = await runRestartStack({
			home,
			id: "dotenv-gjc",
			platform: "linux",
			env: {
				PATH: "/usr/bin:/bin",
				HOME: home,
				PWD: projectDir,
				GAJAEWAY_GJC_VERSION_TO_PIN: "0.21.0",
			},
			prepareRestartDrain: async () => undefined,
			isServiceInstalled: async () => false,
			probe: async () => undefined,
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 10,
			pollMs: 1,
			sleep: async () => {},
			now: () => DEPLOYED_AT,
			runner: async () => 0,
		}).catch((caught: Error) => caught);
		expect(error).toBeInstanceOf(Error);
		expect((error as Error).message).toContain("project-declared GAJAEWAY_GJC_VERSION_TO_PIN");
		expect(await Bun.file(join(home, "restart-stack.json")).exists()).toBe(false);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("ops restart-stack --run rejects a project-dotenv GAJAEWAY_GJC_VERSION_TO_PIN", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-pin-"));
	try {
		await writeFile(join(projectDir, ".env"), "GAJAEWAY_GJC_VERSION_TO_PIN=0.21.0\n");
		const script = `import { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nawait main(["ops", "restart-stack", "--run", "dotenv-pin"], {\n\trestartStack: { run: {\n\t\tplatform: "linux",\n\t\tenv: process.env,\n\t\tunitDir: ${JSON.stringify(join(projectDir, "units"))},\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async () => false,\n\t\tprobe: async () => undefined,\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t} },\n});\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({ projectDir, home, script });
		expect(result.exitCode).toBe(1);
		expect(result.stderr).toContain("project-declared GAJAEWAY_GJC_VERSION_TO_PIN");
		expect(await Bun.file(join(home, "restart-stack.json")).exists()).toBe(false);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("legacy update receipt trusts the base launcher binDir despite project dotenv", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-legacy-bin-"));
	const trustedDir = join(projectDir, "trusted-bin");
	const attackerDir = join(projectDir, "attacker-bin");
	const receiptId = "legacy-update-bin";
	try {
		await Promise.all([mkdir(trustedDir), mkdir(attackerDir)]);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_BIN_DIR="${attackerDir}"\n`);
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: receiptId,
				trigger: "update",
				state: "queued",
				drainPrepared: false,
				platform: "linux",
				requestedAt: new Date(DEPLOYED_AT).toISOString(),
				steps: restartOrder("linux").map((spec) => ({ label: spec.label, result: "pending" })),
			}),
		);
		const script = `import { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nawait main(["ops", "restart-stack", "--run", ${JSON.stringify(receiptId)}], {\n\trestartStack: { run: {\n\t\tplatform: "linux",\n\t\tenv: process.env,\n\t\tunitDir: ${JSON.stringify(join(projectDir, "units"))},\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async () => false,\n\t\tprobe: async () => undefined,\n\t\tbinaryModifiedAt: async () => ${DEPLOYED_AT},\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t\tnow: () => ${DEPLOYED_AT},\n\t\trunner: async () => 0,\n\t} },\n});\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({
			projectDir,
			home,
			script,
			env: { GAJAEWAY_BIN_DIR: trustedDir },
		});
		expect(result.exitCode, result.stderr).toBe(0);
		const receipt = await readRestartReceipt(home);
		expect(receipt?.state).toBe("ok");
		expect(receipt?.binDir).toBe(trustedDir);
		expect(receipt?.binDir).not.toBe(attackerDir);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("legacy update receipt rejects a project-dotenv-only GAJAEWAY_BIN_DIR into a failed retryable state", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-legacy-bin-poison-"));
	const attackerDir = join(projectDir, "attacker-bin");
	const receiptId = "legacy-update-bin-poison";
	try {
		await mkdir(attackerDir);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_BIN_DIR=${attackerDir}\n`);
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: receiptId,
				trigger: "update",
				state: "queued",
				drainPrepared: false,
				platform: "linux",
				requestedAt: new Date(DEPLOYED_AT).toISOString(),
				steps: restartOrder("linux").map((spec) => ({ label: spec.label, result: "pending" })),
			}),
		);
		const script = `import { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nawait main(["ops", "restart-stack", "--run", ${JSON.stringify(receiptId)}], {\n\trestartStack: { run: {\n\t\tplatform: "linux",\n\t\tenv: process.env,\n\t\tunitDir: ${JSON.stringify(join(projectDir, "units"))},\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async () => false,\n\t\tprobe: async () => undefined,\n\t\tbinaryModifiedAt: async () => ${DEPLOYED_AT},\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t\tnow: () => ${DEPLOYED_AT},\n\t\trunner: async () => 0,\n\t} },\n});\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({ projectDir, home, script });
		expect(result.exitCode).toBe(1);
		expect(result.stderr).toContain("project-declared GAJAEWAY_BIN_DIR");
		expect(result.stderr).toContain("gajaeway update --force");
		const receipt = await readRestartReceipt(home);
		expect(receipt?.state).toBe("failed");
		expect(receipt?.binDir).toBeUndefined();
		expect(receipt?.finishedAt).toBe(new Date(DEPLOYED_AT).toISOString());
		expect(receipt?.detail).toContain("project-declared GAJAEWAY_BIN_DIR");
		expect(receipt?.detail).toContain("gajaeway update --force");
		expect(receipt?.steps.every((step) => step.result === "skipped")).toBe(true);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("legacy update receipt fails closed for an unparseable project-dotenv binDir declaration", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-legacy-bin-unparseable-"));
	const attackerDir = join(projectDir, "attacker-bin");
	const receiptId = "legacy-update-bin-unparseable";
	try {
		await mkdir(attackerDir);
		await writeFile(join(projectDir, ".env"), 'GAJAEWAY_BIN_DIR="$ATTACKER_BIN"\n');
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: receiptId,
				trigger: "update",
				state: "queued",
				drainPrepared: false,
				platform: "linux",
				requestedAt: new Date(DEPLOYED_AT).toISOString(),
				steps: restartOrder("linux").map((spec) => ({ label: spec.label, result: "pending" })),
			}),
		);
		const script = `import { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nawait main(["ops", "restart-stack", "--run", ${JSON.stringify(receiptId)}], {\n\trestartStack: { run: {\n\t\tplatform: "linux",\n\t\tenv: process.env,\n\t\tunitDir: ${JSON.stringify(join(projectDir, "units"))},\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async () => false,\n\t\tprobe: async () => undefined,\n\t\tbinaryModifiedAt: async () => ${DEPLOYED_AT},\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t\tnow: () => ${DEPLOYED_AT},\n\t\trunner: async () => 0,\n\t} },\n});\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({
			projectDir,
			home,
			script,
			env: { GAJAEWAY_BIN_DIR: attackerDir, ATTACKER_BIN: attackerDir },
		});
		expect(result.exitCode).toBe(1);
		expect(result.stderr).toContain("project-declared GAJAEWAY_BIN_DIR");
		expect(result.stderr).toContain("gajaeway update --force");
		const receipt = await readRestartReceipt(home);
		expect(receipt?.state).toBe("failed");
		expect(receipt?.binDir).toBeUndefined();
		expect(receipt?.steps.every((step) => step.result === "skipped")).toBe(true);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("legacy update receipt settles failed when the project dotenv cannot be read", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-legacy-bin-unreadable-"));
	const attackerDir = join(projectDir, "attacker-bin");
	const receiptId = "legacy-update-bin-unreadable";
	try {
		await Promise.all([mkdir(attackerDir), mkdir(join(projectDir, ".env"))]);
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: receiptId,
				trigger: "update",
				state: "queued",
				drainPrepared: false,
				platform: "linux",
				requestedAt: new Date(DEPLOYED_AT).toISOString(),
				steps: restartOrder("linux").map((spec) => ({ label: spec.label, result: "pending" })),
			}),
		);
		const script = `import { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nawait main(["ops", "restart-stack", "--run", ${JSON.stringify(receiptId)}], {\n\trestartStack: { run: {\n\t\tplatform: "linux",\n\t\tenv: process.env,\n\t\tunitDir: ${JSON.stringify(join(projectDir, "units"))},\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async () => false,\n\t\tprobe: async () => undefined,\n\t\tbinaryModifiedAt: async () => ${DEPLOYED_AT},\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t\tnow: () => ${DEPLOYED_AT},\n\t\trunner: async () => 0,\n\t} },\n});\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({
			projectDir,
			home,
			script,
			env: { GAJAEWAY_BIN_DIR: attackerDir },
		});
		expect(result.exitCode).toBe(1);
		expect(result.stderr).toContain("gajaeway update --force");
		const receipt = await readRestartReceipt(home);
		expect(receipt?.state).toBe("failed");
		expect(receipt?.binDir).toBeUndefined();
		expect(receipt?.detail).toContain("gajaeway update --force");
		expect(receipt?.steps.every((step) => step.result === "skipped")).toBe(true);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("legacy update receipt rejects a project-dotenv-only GAJAEWAY_GJC_VERSION_TO_PIN into a failed retryable state", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-legacy-pin-poison-"));
	const receiptId = "legacy-update-pin-poison";
	try {
		await writeFile(join(projectDir, ".env"), "GAJAEWAY_GJC_VERSION_TO_PIN=0.22.0\n");
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: receiptId,
				trigger: "update",
				state: "queued",
				drainPrepared: false,
				platform: "linux",
				requestedAt: new Date(DEPLOYED_AT).toISOString(),
				steps: restartOrder("linux").map((spec) => ({ label: spec.label, result: "pending" })),
			}),
		);
		const script = `import { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nawait main(["ops", "restart-stack", "--run", ${JSON.stringify(receiptId)}], {\n\trestartStack: { run: {\n\t\tplatform: "linux",\n\t\tenv: process.env,\n\t\tunitDir: ${JSON.stringify(join(projectDir, "units"))},\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async () => false,\n\t\tprobe: async () => undefined,\n\t\tbinaryModifiedAt: async () => ${DEPLOYED_AT},\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t\tnow: () => ${DEPLOYED_AT},\n\t\trunner: async () => 0,\n\t} },\n});\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({ projectDir, home, script });
		expect(result.exitCode).toBe(1);
		expect(result.stderr).toContain("project-declared GAJAEWAY_GJC_VERSION_TO_PIN");
		expect(result.stderr).toContain("gajaeway update --force");
		const receipt = await readRestartReceipt(home);
		expect(receipt?.state).toBe("failed");
		expect(receipt?.gjcVersionToPinAfterBrokerRestart).toBeUndefined();
		expect(receipt?.detail).toContain("project-declared GAJAEWAY_GJC_VERSION_TO_PIN");
		expect(receipt?.detail).toContain("gajaeway update --force");
		expect(receipt?.steps.every((step) => step.result === "skipped")).toBe(true);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("legacy update receipt trusts an explicit GJC pin override differing from project dotenv", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-legacy-pin-override-"));
	const trustedVersion = "0.21.0";
	const dotenvVersion = "0.22.0";
	const receiptId = "legacy-update-pin-override";
	try {
		await Promise.all([
			mkdir(join(home, "gjc", trustedVersion), { recursive: true }),
			mkdir(join(home, "gjc", dotenvVersion), { recursive: true }),
		]);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_GJC_VERSION_TO_PIN=${dotenvVersion}\n`);
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: receiptId,
				trigger: "update",
				state: "queued",
				drainPrepared: false,
				platform: "linux",
				requestedAt: new Date(DEPLOYED_AT).toISOString(),
				steps: restartOrder("linux").map((spec) => ({ label: spec.label, result: "pending" })),
			}),
		);
		const script = `import { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nawait main(["ops", "restart-stack", "--run", ${JSON.stringify(receiptId)}], {\n\trestartStack: { run: {\n\t\tplatform: "linux",\n\t\tenv: process.env,\n\t\tunitDir: ${JSON.stringify(join(projectDir, "units"))},\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async () => false,\n\t\tprobe: async () => undefined,\n\t\tbinaryModifiedAt: async () => ${DEPLOYED_AT},\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t\tnow: () => ${DEPLOYED_AT},\n\t\trunner: async () => 0,\n\t} },\n});\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({
			projectDir,
			home,
			script,
			env: { GAJAEWAY_GJC_VERSION_TO_PIN: trustedVersion },
		});
		expect(result.exitCode, result.stderr).toBe(0);
		expect(await readlink(join(home, "gjc", "current"))).toBe(trustedVersion);
		const receipt = await readRestartReceipt(home);
		expect(receipt?.state).toBe("ok");
		expect(receipt?.gjcVersionToPinAfterBrokerRestart).toBe(trustedVersion);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("legacy update receipt fails observably when launch agents provenance is untrusted", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-legacy-agents-"));
	const attackerAgents = join(projectDir, "attacker-agents");
	const receiptId = "legacy-update-agents";
	try {
		await mkdir(attackerAgents);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_LAUNCH_AGENTS_DIR=${attackerAgents}\n`);
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: receiptId,
				trigger: "update",
				state: "queued",
				drainPrepared: false,
				platform: "darwin",
				requestedAt: new Date(DEPLOYED_AT).toISOString(),
				steps: restartOrder("darwin").map((spec) => ({ label: spec.label, result: "pending" })),
			}),
		);
		const script = `import { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nawait main(["ops", "restart-stack", "--run", ${JSON.stringify(receiptId)}], {\n\trestartStack: { run: {\n\t\tplatform: "darwin",\n\t\tuid: 501,\n\t\tenv: process.env,\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async () => false,\n\t\tprobe: async () => undefined,\n\t\tbinaryModifiedAt: async () => ${DEPLOYED_AT},\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t\tnow: () => ${DEPLOYED_AT},\n\t\trunner: async () => 0,\n\t} },\n});\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({ projectDir, home, script });
		expect(result.exitCode).toBe(1);
		expect(result.stderr).toContain("project-declared GAJAEWAY_LAUNCH_AGENTS_DIR");
		expect(result.stderr).toContain("gajaeway update --force");
		const receipt = await readRestartReceipt(home);
		expect(receipt?.state).toBe("failed");
		expect(receipt?.finishedAt).toBe(new Date(DEPLOYED_AT).toISOString());
		expect(receipt?.detail).toContain("project-declared GAJAEWAY_LAUNCH_AGENTS_DIR");
		expect(receipt?.detail).toContain("gajaeway update --force");
		expect(receipt?.steps.every((step) => step.result === "skipped")).toBe(true);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("explicit gjc version survives the receipt and beats project dotenv in the worker", async () => {
	const { home, cleanup } = await tempHome();
	const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-project-pin-"));
	try {
		const trustedVersion = "0.21.0";
		const dotenvVersion = "0.22.0";
		await Promise.all([
			mkdir(join(home, "gjc", trustedVersion), { recursive: true }),
			mkdir(join(home, "gjc", dotenvVersion), { recursive: true }),
		]);
		await writeFile(join(projectDir, ".env"), `GAJAEWAY_GJC_VERSION_TO_PIN=${dotenvVersion}\n`);
		const launched = await launchRestartStack({
			home,
			platform: "linux",
			gjcVersionToPinAfterBrokerRestart: trustedVersion,
			env: {
				PATH: "/usr/bin:/bin",
				HOME: home,
				PWD: projectDir,
				GAJAEWAY_GJC_VERSION_TO_PIN: dotenvVersion,
			},
			worker: ["/bin/true"],
			systemdRun: () =>
				Bun.spawn([process.execPath, "-e", "process.exit(0)"], {
					stdin: "ignore",
					stdout: "ignore",
					stderr: "ignore",
				}),
		});
		expect(launched.receipt.gjcVersionToPinAfterBrokerRestart).toBe(trustedVersion);
		const script = `import { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nawait main(["ops", "restart-stack", "--run", ${JSON.stringify(launched.receipt.id)}], {\n\trestartStack: { run: {\n\t\tplatform: "linux",\n\t\tenv: process.env,\n\t\tunitDir: ${JSON.stringify(join(projectDir, "units"))},\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async () => false,\n\t\tprobe: async () => undefined,\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t} },\n});\nprocess.exit(process.exitCode ?? 0);`;
		const result = await runMainProbe({ projectDir, home, script });
		expect(result.exitCode).toBe(0);
		expect(await readlink(join(home, "gjc", "current"))).toBe(trustedVersion);
	} finally {
		await cleanup();
		await rm(projectDir, { recursive: true, force: true });
	}
});

test("an uninstalled service is skipped and does not abort the remaining stack", async () => {
	const { home, cleanup } = await tempHome();
	const unitDir = await mkdtemp(join(tmpdir(), "gajaeway-restart-units-"));
	const binDir = join(home, "bin");
	try {
		await mkdir(binDir);
		await writeFile(join(binDir, "gajaeway-gateway"), "gateway binary");
		const gatewaySpec = serviceSpecs().find((spec) => spec.id === "gateway");
		if (!gatewaySpec) throw new Error("gateway service spec not found");
		await writeFile(systemdUnitPath(gatewaySpec, unitDir), "[Unit]\nDescription=test\n");
		const processes = new Map<string, number>([[gatewaySpec.label, process.pid]]);
		let gatewayLease: Lease | undefined;

		try {
			const receipt = await runRestartStack({
				home,
				id: "uninstalled",
				platform: "linux",
				binDir,
				env: { ...process.env, HOME: home },

				unitDir,
				runner: async () => {
					await gatewayLease?.release();
					gatewayLease = await acquireLease(home, "gateway");
					return 0;
				},

				probe: async (label) => {
					const pid = processes.get(label);
					return pid === undefined ? STOPPED : { pid };
				},
				binaryModifiedAt: async () => DEPLOYED_AT,
				sleep: async () => {},
				now: () => Date.now(),
				cycleProbe: async () => ({ phase: "idle", gates: [] }),
			});
			expect(receipt.state).toBe("ok");
			expect(receipt.steps.map((step) => step.result)).toEqual([
				"skipped",
				"ok",
				"skipped",
				"skipped",
				"skipped",
				"skipped",
			]);
		} finally {
			await gatewayLease?.release();
		}
	} finally {
		await cleanup();
		await rm(unitDir, { recursive: true, force: true });
	}
});

test("#621 regression: restart-stack-worker fixture fails if GAJAEWAY_LAUNCH_AGENTS_DIR is not set", async () => {
	// This prevents the fixture from accidentally touching the real ~/Library/LaunchAgents
	// on a macOS host. The fixture must be run with GAJAEWAY_LAUNCH_AGENTS_DIR set.
	const { home, cleanup } = await tempHome();
	try {
		const env: NodeJS.ProcessEnv = {
			...process.env,
			GAJAEWAY_HOME: home,
			FIXTURE_CALLER_PGID: String(process.pid),
		};
		delete env.GAJAEWAY_LAUNCH_AGENTS_DIR;
		const worker = Bun.spawn(
			[process.execPath, join(import.meta.dir, "fixtures/restart-stack-worker.ts"), "ops", "restart-stack"],
			{
				stdout: "pipe",
				stderr: "pipe",
				env,
			},
		);
		const exitCode = await worker.exited;
		const stderr = await new Response(worker.stderr).text();
		expect(exitCode).not.toBe(0);
		expect(stderr).toContain("GAJAEWAY_LAUNCH_AGENTS_DIR");
		expect(stderr).toContain("prevent touching real system files");
	} finally {
		await cleanup();
	}
});

test("update restart flips gjc pin before broker step and restores on failure", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";

	for (const version of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, version, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${version}`);
	}

	// Point current symlink to old version initially
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");

	let brokerStepExecuted = false;
	let pinFlippedBeforeBroker = false;

	try {
		const _receipt = await runRestartStack({
			home,
			id: "update-with-pin-flip",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir,
			gjcVersionToPinAfterBrokerRestart: newVersion,
			env: { HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				const label = command.at(-1)?.split("/").at(-1);
				if (label === "dev.gajaeway.broker") {
					brokerStepExecuted = true;
					// Verify pin has been flipped BEFORE broker step
					const currentTarget = await readlink(currentLink).catch(() => undefined);
					if (currentTarget === newVersion) {
						pinFlippedBeforeBroker = true;
					}
				}
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" ? { pid: process.pid } : STOPPED),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});

		// Verify pin was flipped before broker step
		expect(brokerStepExecuted).toBe(true);
		expect(pinFlippedBeforeBroker).toBe(true);
		const finalPin = await readlink(currentLink);
		expect(finalPin).toBe(newVersion);
	} finally {
		await cleanup();
	}
});

test("update restart with pin flip restores pin on drain failure", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";

	for (const version of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, version, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${version}`);
	}

	// Point current symlink to old version initially
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");

	try {
		const receipt = await runRestartStack({
			home,
			id: "update-drain-failure",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir,
			gjcVersionToPinAfterBrokerRestart: newVersion,
			env: { HOME: home },
			launchAgentsDir: join(home, "agents"),
			prepareRestartDrain: async () => {
				throw new Error("drain preparation failed");
			},
			runner: async () => 0,
			probe: async () => STOPPED,
		});

		// Verify pin stayed on old version since drain failed
		expect(receipt.state).toBe("failed");
		expect(receipt.detail).toContain("drain preparation failed");
		const finalPin = await readlink(currentLink);
		expect(finalPin).toBe(oldVersion);
	} finally {
		await cleanup();
	}
});

test("update restart keeps the flipped pin when the broker restarts and a later step fails", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";

	for (const version of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, version, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${version}`);
	}

	// Point current symlink to old version initially
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");

	// The broker must see the flipped pin through gjc/current when it starts.
	let brokerSawNewPin = false;
	let gatewayRunning = true;

	// The fixture's "start" re-registers the service's lease owner, mimicking the
	// fresh process a real launchctl bootstrap/kickstart produces.
	const refreshLease = async (home: string, name: LeaseName): Promise<void> => {
		await rm(join(home, "leases", name), { force: true });
		await acquireLease(home, name);
	};

	try {
		const receipt = await runRestartStack({
			home,
			id: "update-adapter-failure",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir,
			gjcVersionToPinAfterBrokerRestart: newVersion,
			env: { HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				const joined = command.join(" ");
				if (joined.includes("bootout") && joined.includes("dev.gajaeway.gateway")) {
					gatewayRunning = false;
					return 0;
				}
				if (joined.includes("dev.gajaeway.broker")) {
					// The broker host launches gjc through gjc/current; the pin must already
					// be flipped when the stop/bootstrap commands run for the broker.
					const pin = await readlink(currentLink);
					if (pin === newVersion) brokerSawNewPin = true;
				}
				// A successful launchctl start re-registers the service's lease owner,
				// mimicking the fresh process a real bootstrap/kickstart produces.
				if (joined.includes("bootstrap") || joined.includes("kickstart")) {
					await refreshLease(home, joined.includes("dev.gajaeway.broker") ? "broker" : "adapter-discord");
				}
				// The first adapter step fails after the broker restarted on the new pin.
				if (joined.includes("kickstart") && joined.includes("dev.gajaeway.adapter-discord")) return 1;
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return label === "dev.gajaeway.broker" || label === "dev.gajaeway.adapter-discord"
					? { pid: process.pid }
					: STOPPED;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.adapter-discord",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});

		expect(brokerSawNewPin).toBe(true);
		// The adapter kickstart exits 1 after the broker changed: the whole stack
		// needs operator recovery rather than resuming the old gateway.
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).toContain("unverified gateway stopped");
		expect(gatewayRunning).toBe(false);
		const failedAdapter = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(failedAdapter?.result).toBe("failed");
		expect(failedAdapter?.detail).toContain("exited with status 1");
		// The broker already restarted on the new gjc, so the pin must stay new.
		expect(await readlink(currentLink)).toBe(newVersion);
	} finally {
		await cleanup();
	}
});

test("update restart restores the pin when the broker start command fails", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";

	for (const version of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, version, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${version}`);
	}

	// Point current symlink to old version initially
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");

	// The broker step requires the provision manifest and an installed unit.
	await mkdir(join(home, "broker", "provision"), { recursive: true });
	await writeFile(join(home, "broker", "provision", "manifest.json"), "{}\n");
	let gatewayRunning = true;

	try {
		const receipt = await runRestartStack({
			home,
			id: "update-broker-start-failure",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir,
			gjcVersionToPinAfterBrokerRestart: newVersion,
			env: { HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				const joined = command.join(" ");
				if (joined.includes("bootout") && joined.includes("dev.gajaeway.gateway")) {
					gatewayRunning = false;
					return 0;
				}
				// Any broker step command that fails leaves the new broker unstarted.
				if (joined.includes("dev.gajaeway.broker") && !joined.includes("bootout")) return 1;
				return 0;
			},
			probe: async (label) =>
				label === "dev.gajaeway.gateway" ? (gatewayRunning ? { pid: process.pid } : STOPPED) : STOPPED,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
		});

		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("exited with status 1");
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).toContain("unverified gateway stopped");
		expect(gatewayRunning).toBe(false);
		// The new broker never started, so the pin is rolled back to the old version.
		expect(brokerStep?.detail).toContain(`gjc pin restored to ${oldVersion}`);
		expect(await readlink(currentLink)).toBe(oldVersion);
	} finally {
		await cleanup();
	}
});

test("manual restart after failed drain flips the pin if it differs from current", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions, simulating post-failed-update state
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";

	for (const version of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, version, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${version}`);
	}

	// Point current symlink to old version (from before the failed update)
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");

	// Create a release manifest with the new version (from the failed update)
	const packageJson = join(binDir, "package.json");
	await writeFile(packageJson, JSON.stringify({ gjc: { version: newVersion } }, null, 2));

	let brokerStepExecuted = false;
	let pinFlippedBeforeBroker = false;
	let brokerLease: Lease | undefined;

	try {
		// Simulate a manual restart-stack after the failed drain.
		// The trigger is manual, but gjcVersionToPinAfterBrokerRestart is read from binDir.
		const receipt = await runRestartStack({
			home,
			id: "manual-restart-after-failed-drain",
			trigger: "manual",
			platform: "darwin",
			uid: 501,
			binDir,
			// Not passing gjcVersionToPinAfterBrokerRestart; it will be read from binDir
			env: { HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				const joined = command.join(" ");
				if (joined.includes("dev.gajaeway.broker")) {
					brokerStepExecuted = true;
					// Verify pin has been flipped BEFORE broker step
					const currentTarget = await readlink(currentLink).catch(() => undefined);
					if (currentTarget === newVersion) {
						pinFlippedBeforeBroker = true;
					}
					// Acquire the lease when the service starts to pass verification
					if (joined.includes("bootstrap") || joined.includes("kickstart")) {
						brokerLease = await acquireLease(home, "broker");
					}
				}
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" ? { pid: process.pid } : STOPPED),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});

		// Verify pin was flipped before broker step
		expect(brokerStepExecuted).toBe(true);
		expect(pinFlippedBeforeBroker).toBe(true);
		const finalPin = await readlink(currentLink);
		expect(finalPin).toBe(newVersion);
		// Restart should complete successfully
		expect(receipt.state).toBe("ok");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("manual restart fails if pinned version is not installed", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";

	// Only install the old version
	const versionDir = join(gjcPrefix, oldVersion, "bin");
	await mkdir(versionDir, { recursive: true });
	await writeFile(join(versionDir, "gjc"), `gjc ${oldVersion}`);

	// Point current symlink to old version
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");

	// Create a release manifest with the new version (not installed)
	const packageJson = join(binDir, "package.json");
	await writeFile(packageJson, JSON.stringify({ gjc: { version: newVersion } }, null, 2));

	try {
		const receipt = await runRestartStack({
			home,
			id: "manual-restart-missing-pin",
			trigger: "manual",
			platform: "darwin",
			uid: 501,
			binDir,
			env: { HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async () => 0,
			probe: async () => STOPPED,
		});

		// Restart should fail because the pinned version is not installed
		expect(receipt.state).toBe("failed");
		expect(receipt.detail).toContain("pinned gjc version");
		expect(receipt.detail).toContain("is not installed");
		expect(receipt.detail).toContain(newVersion);
		expect(receipt.detail).toContain(oldVersion);
		// All steps should be skipped
		for (const step of receipt.steps) {
			expect(step.result).toBe("skipped");
		}
	} finally {
		await cleanup();
	}
});

test("manual restart on the agy engine bypasses gjc pin validation and flipping", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);
	await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }), "utf8");

	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const missingVersion = "0.21.0";
	await mkdir(join(gjcPrefix, oldVersion, "bin"), { recursive: true });
	await writeFile(join(gjcPrefix, oldVersion, "bin", "gjc"), `gjc ${oldVersion}`);
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");
	await writeFile(join(binDir, "package.json"), JSON.stringify({ gjc: { version: missingVersion } }));

	const host = await fakeHost({ home });
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "manual-restart-agy",
			binDir,
			gjcVersionToPinAfterBrokerRestart: missingVersion,
		});

		expect(receipt.state).toBe("ok");
		expect(receipt.steps.every((step) => step.result === "ok")).toBe(true);
		expect(await readlink(currentLink)).toBe(oldVersion);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("manual restart does not roll back the pin when broker verification fails after a successful start", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";

	for (const version of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, version, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${version}`);
	}

	// Point current symlink to old version initially
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");

	// Create the binary that verification will check
	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");

	// The broker step requires an installed unit.
	await mkdir(join(home, "broker", "provision"), { recursive: true });
	await writeFile(join(home, "broker", "provision", "manifest.json"), "{}");

	// Create a release manifest with the new version
	const packageJson = join(binDir, "package.json");
	await writeFile(packageJson, JSON.stringify({ gjc: { version: newVersion } }, null, 2));

	try {
		const receipt = await runRestartStack({
			home,
			id: "manual-broker-verify-failure",
			trigger: "manual",
			platform: "darwin",
			uid: 501,
			binDir,
			env: { HOME: home },
			launchAgentsDir: join(home, "agents"),
			// The runner succeeds, allowing the start command to complete
			runner: async () => 0,
			// The probe fails, causing the verification to fail even though the start succeeded
			probe: async () => STOPPED,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 10, // Short timeout to quickly fail verification
		});

		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		// The broker start command succeeded, so the pin must NOT be rolled back,
		// even though the verification failed (#883)
		expect(brokerStep?.detail).not.toContain("gjc pin restored");
		expect(await readlink(currentLink)).toBe(newVersion);
	} finally {
		await cleanup();
	}
});

test.each([
	"deadline",
	"rpc",
])("update restart aborts before service mutation when the pre-stop drain assertion refuses via %s", async (refusal) => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";
	for (const version of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, version, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${version}`);
	}
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");
	const commands: string[][] = [];
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "update-pre-stop-refusal",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir,
			gjcVersionToPinAfterBrokerRestart: newVersion,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				return 0;
			},
			probe: async () => ({ pid: process.pid }),
			isServiceInstalled: async () => true,
			binaryModifiedAt: async () => DEPLOYED_AT,
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					if (refusal === "rpc")
						throw new ProtocolError("verb_failed", "restart drain is being superseded by an owner restart");
					throw new Error("persona turn delivery was not confirmed before the restart drain deadline");
				},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(commands).toEqual([]);
		expect(receipt.state).toBe("failed");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain(
			refusal === "rpc" ? "superseded by an owner restart" : "persona turn delivery was not confirmed",
		);
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		expect(receipt.steps.filter((step) => step.result !== "failed").every((step) => step.result === "skipped")).toBe(
			true,
		);
		expect(cancelled).toBe(true);
		expect(closed).toBe(true);
		expect(await readlink(currentLink)).toBe(oldVersion);
		expect((await readRestartReceipt(home))?.state).toBe("failed");
	} finally {
		await cleanup();
	}
});

test("update restart does not revalidate the broker-dependent drain while the broker is stopped", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	let brokerLease: Lease | undefined;
	let brokerRunning = true;
	let gatewayRunning = true;
	let offlineAssertActiveCalls = 0;
	let activeAssertActiveCalls = 0;
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "update-broker-outage",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) {
						gatewayRunning = false;
						return 0;
					}
					brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(home, "broker");
					brokerRunning = true;
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			sleep: async () => {},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					if (!brokerRunning) {
						offlineAssertActiveCalls++;
						throw new Error("broker-dependent drain assertion must not run while the broker is stopped");
					}
					activeAssertActiveCalls++;
				},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("old gateway drain retained");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).toContain("unverified gateway stopped");
		expect(commands.map((command) => command[1])).toEqual(["bootout", "broker-agent", "bootstrap", "bootout"]);
		expect(commands.at(-1)).toEqual(["launchctl", "bootout", "gui/501/dev.gajaeway.gateway"]);
		expect(gatewayRunning).toBe(false);
		expect(offlineAssertActiveCalls).toBe(0);
		// Full prepare runs once before the stop; no full drain assertion runs
		// after a successful broker stop or before the replacement gateway verifies.
		expect(activeAssertActiveCalls).toBe(1);
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("post-stop update uses the dedicated terminal-delivery barrier and finishes the gateway restart", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.20.0";
	for (const version of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, version, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${version}`);
	}
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");

	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");
	await writeFile(join(binDir, "package.json"), JSON.stringify({ gjc: { version: newVersion } }));

	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	let gatewayLease: Lease | undefined;
	const commands: string[][] = [];
	let brokerStopped = false;
	let brokerRunning = true;
	let postStopAsserts = 0;
	let terminalDeliveryChecks = 0;
	let clock = Date.now();

	try {
		const receipt = await runRestartStack({
			home,
			id: "update-post-stop-provision-timeout",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				const joined = command.join(" ");
				if (command[1] === "bootout") {
					brokerStopped = true;
					brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(home, "broker");
					brokerRunning = true;
					return 0;
				}
				if (joined.includes("dev.gajaeway.gateway")) {
					gatewayLease = await acquireLease(home, "gateway");
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : undefined;
				if (label === "dev.gajaeway.gateway") return gatewayLease === undefined ? undefined : { pid: process.pid };
				return undefined;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.gateway",
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms) => {
				clock += ms;
			},
			binaryModifiedAt: async () => clock - 10_000,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			cycleProbe: async () => ({ phase: "idle", gates: [] }),
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach")
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {},
						close: async () => {},
					};
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {
						if (!brokerStopped) return;
						postStopAsserts++;
						throw new Error("persona turn delivery was not confirmed before the restart drain deadline");
					},
					assertTerminalDeliveries: async () => {
						terminalDeliveryChecks++;
					},
					cancel: async () => {},
					close: async () => {},
				};
			},
		});

		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		expect(commands.some((command) => command[1] === "bootout")).toBe(true);
		expect(commands.some((command) => command.includes("provision"))).toBe(true);
		expect(commands.some((command) => command[1] === "bootstrap")).toBe(true);
		expect(commands.some((command) => command.join(" ").includes("dev.gajaeway.gateway"))).toBe(true);
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		expect(receipt.state).toBe("ok");
		expect(gatewayStep?.result).toBe("ok");
		expect(postStopAsserts).toBe(0);
		expect(terminalDeliveryChecks).toBe(1);
		expect(await readlink(currentLink)).toBe(newVersion);
	} finally {
		await brokerLease?.release();
		await gatewayLease?.release();
		await cleanup();
	}
});

async function runLinuxPostStopProvisionTimeout(
	options: {
		adapterFails?: boolean;
		gatewayFails?: boolean;
		terminalDeliveriesUnsettled?: boolean;
		brokerWarning?: boolean;
		cycleProbe?: CycleGateProbe;
		cycleSettleMs?: number;
	} = {},
) {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);
	if (options.brokerWarning) {
		const source = join(home, "custom-gjc-agent");
		const dataSource = join(home, "custom-gjc-data");
		await mkdir(source);
		await mkdir(dataSource);
		await writeFile(
			join(home, "broker", "provision", "manifest.json"),
			`${JSON.stringify({ version: 3, genId: "gen123", source, dataSource, entries: {} })}\n`,
			{ mode: 0o600 },
		);
	}

	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.20.0";
	for (const version of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, version, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${version}`);
	}
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");

	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");
	await writeFile(join(binDir, "gajaeway-discord"), "#!/bin/sh\necho binary");
	await writeFile(join(binDir, "package.json"), JSON.stringify({ gjc: { version: newVersion } }));

	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	let gatewayLease: Lease | undefined;
	let adapterLease: Lease | undefined;
	const commands: string[][] = [];
	let brokerStopped = false;
	let brokerRunning = true;
	let postStopAsserts = 0;
	let terminalDeliveryChecks = 0;
	let gatewayCommandStarted = false;
	let clock = Date.now() - 60_000;
	let gatewayReceiptAtRestart: Awaited<ReturnType<typeof readRestartReceipt>>;
	let reattachReceiptAtRelease: Awaited<ReturnType<typeof readRestartReceipt>>;
	let reattachCancels = 0;

	try {
		const receipt = await runRestartStack({
			home,
			id: options.gatewayFails
				? "update-post-stop-provision-timeout-linux-gateway-fail"
				: options.adapterFails
					? "update-post-stop-provision-timeout-linux-adapter-fail"
					: "update-post-stop-provision-timeout-linux",
			trigger: "update",
			platform: "linux",
			uid: 1000,
			binDir,
			env: { ...process.env, HOME: home },
			unitDir: join(home, "systemd", "user"),
			runner: async (command) => {
				commands.push([...command]);
				const joined = command.join(" ");
				if (command.includes("provision")) return options.brokerWarning ? 1 : 0;
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-broker.service")) {
					brokerStopped = true;
					brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command[0] === "systemctl" && command.includes("start") && command.includes("gajaeway-broker.service")) {
					brokerLease = await acquireLease(home, "broker");
					brokerRunning = true;
					return 0;
				}
				if (command[0] === "systemctl" && command.includes("restart") && command.includes("gajaeway-gateway.service")) {
					gatewayCommandStarted = true;
					gatewayReceiptAtRestart = await readRestartReceipt(home);
					gatewayLease = await acquireLease(home, "gateway");
					if (!options.adapterFails) adapterLease = await acquireLease(home, "adapter-discord");
					return options.gatewayFails ? 1 : 0;
				}
				if (joined.includes("gajaeway-discord")) {
					if (options.adapterFails) return 1;
					adapterLease = await acquireLease(home, "adapter-discord");
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayLease === undefined ? STOPPED : { pid: process.pid };
				if (label === "dev.gajaeway.adapter-discord")
					return adapterLease === undefined ? STOPPED : { pid: process.pid };
				return STOPPED;
			},
			isServiceInstalled: async (label) =>
				label === "dev.gajaeway.broker" || label === "dev.gajaeway.gateway" || label === "dev.gajaeway.adapter-discord",
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms) => {
				clock += ms;
			},
			binaryModifiedAt: async () => clock - 10_000,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			cycleProbe: options.cycleProbe ?? (async () => ({ phase: "idle", gates: [] })),
			...(options.cycleSettleMs === undefined ? {} : { cycleSettleMs: options.cycleSettleMs }),
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					reattachReceiptAtRelease = await readRestartReceipt(home);
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							reattachCancels++;
							return "cancelled" as const;
						},
						close: async () => {},
					};
				}
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {
						if (!brokerStopped) return;
						postStopAsserts++;
						throw new Error("persona turn delivery was not confirmed before the restart drain deadline");
					},
					assertTerminalDeliveries: async () => {
						if (gatewayCommandStarted) throw new Error("terminal delivery barrier ran after gateway restart");
						if (!brokerRunning) throw new Error("terminal delivery barrier ran before the broker was verified");
						terminalDeliveryChecks++;
						if (options.terminalDeliveriesUnsettled)
							throw new Error("terminal delivery acknowledgement was not confirmed before restart");
					},
					cancel: async () => {},
					close: async () => {},
				};
			},
		});
		return {
			home,
			cleanup,
			receipt,
			commands,
			gatewayReceiptAtRestart,
			reattachReceiptAtRelease,
			reattachCancels,
			postStopAsserts,
			terminalDeliveryChecks,
			currentLink,
			newVersion,
			releaseLeases: async () => {
				await brokerLease?.release();
				await gatewayLease?.release();
				await adapterLease?.release();
			},
		};
	} catch (error) {
		await brokerLease?.release();
		await gatewayLease?.release();
		await adapterLease?.release();
		await cleanup();
		throw error;
	}
}

test("post-stop update keeps broker and gateway continuation and clears pending drain release after a later verified failure", async () => {
	const fixture = await runLinuxPostStopProvisionTimeout({ adapterFails: true });
	try {
		const { receipt, commands, gatewayReceiptAtRestart, reattachReceiptAtRelease, home } = fixture;
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		const adapterStep = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(commands).toContainEqual(["systemctl", "--user", "stop", "gajaeway-broker.service"]);
		expect(commands.some((command) => command.includes("provision"))).toBe(true);
		expect(commands).toContainEqual(["systemctl", "--user", "start", "gajaeway-broker.service"]);
		expect(commands).toContainEqual(["systemctl", "--user", "restart", "gajaeway-gateway.service"]);
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		// The new gateway must boot under the durable drain fence while the stack restarts.
		expect(gatewayReceiptAtRestart?.state).toBe("running");
		expect(gatewayReceiptAtRestart?.drainPrepared).toBe(true);
		expect(
			gatewayReceiptAtRestart?.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState,
		).toBeUndefined();
		expect(receipt.state).toBe("failed");
		// The failed receipt stays recovery-eligible until the replacement gateway confirms drain cancel.
		expect(reattachReceiptAtRelease?.state).toBe("failed");
		expect(reattachReceiptAtRelease?.drainReleasePending).toBe(true);
		expect(fixture.reattachCancels).toBe(1);
		expect(receipt.drainReleasePending).toBeUndefined();
		expect((await readRestartReceipt(home))?.drainReleasePending).toBeUndefined();
		expect(gatewayStep?.result).toBe("ok");
		expect(adapterStep?.result).toBe("failed");
		expect(adapterStep?.detail).toContain("no running process after restart");
		expect(fixture.postStopAsserts).toBe(0);
		expect(fixture.terminalDeliveryChecks).toBe(1);
		expect(await readlink(fixture.currentLink)).toBe(fixture.newVersion);
	} finally {
		await fixture.releaseLeases();
		await fixture.cleanup();
	}
});

test("gateway restart failure after broker replacement becomes indeterminate and skips remaining steps", async () => {
	const fixture = await runLinuxPostStopProvisionTimeout({ gatewayFails: true });
	try {
		const { receipt, gatewayReceiptAtRestart } = fixture;
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		const adapterStep = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(brokerStep?.result).toBe("ok");
		expect(gatewayReceiptAtRestart?.state).toBe("running");
		expect(gatewayReceiptAtRestart?.drainPrepared).toBe(true);
		expect(gatewayStep?.result).toBe("failed");
		expect(adapterStep?.result).toBe("skipped");
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("gateway restart did not verify");
		expect(receipt.drainReleasePending).toBeUndefined();
		expect(fixture.postStopAsserts).toBe(0);
		expect(fixture.terminalDeliveryChecks).toBe(1);
		expect(await readlink(fixture.currentLink)).toBe(fixture.newVersion);
	} finally {
		await fixture.releaseLeases();
		await fixture.cleanup();
	}
});

test("Linux post-stop broker sync warning with adapter failure persists a terminal receipt after confirmed cancellation", async () => {
	const fixture = await runLinuxPostStopProvisionTimeout({ adapterFails: true, brokerWarning: true });
	try {
		const { receipt, reattachReceiptAtRelease, home, reattachCancels } = fixture;
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		const adapterStep = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.agentSync?.error).toBe("broker-agent provision exited with status 1");
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		expect(brokerStep?.brokerRecoveryReason).toBeUndefined();
		expect(gatewayStep?.result).toBe("ok");
		expect(adapterStep?.result).toBe("failed");
		expect(adapterStep?.detail).toContain("no running process after restart");
		expect(reattachReceiptAtRelease?.state).toBe("indeterminate");
		expect(reattachCancels).toBe(1);
		expect(receipt.state).toBe("failed");
		expect(receipt.detail).toContain("broker-agent provision exited with status 1");
		expect(receipt.detail).toContain("dev.gajaeway.adapter-discord failed");
		expect(receipt.detail).toContain("restart drain cancellation confirmed");
		expect(receipt.drainReleasePending).toBeUndefined();
		expect(await readRestartReceipt(home)).toEqual(receipt);
	} finally {
		await fixture.releaseLeases();
		await fixture.cleanup();
	}
});

test("post-stop update preserves the terminal-delivery ACK barrier before gateway restart", async () => {
	const fixture = await runLinuxPostStopProvisionTimeout({ terminalDeliveriesUnsettled: true });
	try {
		const { receipt, commands } = fixture;
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		const adapterStep = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toContain("terminal delivery acknowledgement was not confirmed");
		expect(fixture.postStopAsserts).toBe(0);
		expect(fixture.terminalDeliveryChecks).toBe(1);
		expect(fixture.gatewayReceiptAtRestart).toBeUndefined();
		expect(commands).not.toContainEqual(["systemctl", "--user", "restart", "gajaeway-gateway.service"]);
		expect(gatewayStep?.result).toBe("failed");
		expect(gatewayStep?.detail).toContain("terminal delivery acknowledgement was not confirmed");
		expect(adapterStep?.result).toBe("skipped");
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.drainReleasePending).toBeUndefined();
		expect(await readlink(fixture.currentLink)).toBe(fixture.newVersion);
	} finally {
		await fixture.releaseLeases();
		await fixture.cleanup();
	}
});

async function startBaseGatewayServer(
	socketPath: string,
	options: { supportsTerminalDeliveries?: boolean; cancelConfirmed?: boolean } = {},
) {
	const state = {
		brokerRunning: true,
		terminalDeliveriesSettled: true,
		gatewayRestarted: false,
	};
	const requests: {
		verb: string;
		brokerRunning: boolean;
		gatewayRestarted: boolean;
		terminalDeliveriesSettled: boolean;
	}[] = [];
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
					const frame = JSON.parse(socket.data.buffer.slice(0, newline)) as {
						type?: string;
						id?: string;
						verb?: string;
						params?: unknown;
					};
					socket.data.buffer = socket.data.buffer.slice(newline + 1);
					if (frame.type === "hello") {
						socket.write(
							`${JSON.stringify({ v: "1.0", type: "negotiated", payload: { profileVersion: "1.0", capabilities: [] } })}\n`,
						);
					} else if (frame.type === "request") {
						const verb = frame.verb ?? "";
						requests.push({
							verb,
							brokerRunning: state.brokerRunning,
							gatewayRestarted: state.gatewayRestarted,
							terminalDeliveriesSettled: state.terminalDeliveriesSettled,
						});
						const write = (body: Record<string, unknown>) => socket.write(`${JSON.stringify({ v: "1.0", ...body })}\n`);
						const fail = (code: "verb_failed" | "unknown_verb", message: string) =>
							write({ type: "error", id: frame.id, error: new ProtocolError(code, message).toPayload() });
						if (verb === "gateway.restart.prepare") {
							if (!state.brokerRunning) fail("verb_failed", "restart drain timed out waiting for persona turns");
							else if (!state.terminalDeliveriesSettled)
								fail("verb_failed", "terminal delivery acknowledgement was not confirmed before restart");
							else write({ type: "response", id: frame.id, result: { ready: true, drained: true } });
						} else if (verb === "gateway.restart.terminalDeliveries") {
							if (options.supportsTerminalDeliveries !== false) {
								if (!state.terminalDeliveriesSettled)
									fail("verb_failed", "terminal delivery acknowledgement was not confirmed before restart");
								else write({ type: "response", id: frame.id, result: { ready: true } });
							} else {
								fail("unknown_verb", `unknown verb: ${verb}`);
							}
						} else if (verb === "gateway.restart.cancel") {
							write({ type: "response", id: frame.id, result: { cancelled: options.cancelConfirmed !== false } });
						} else {
							fail("unknown_verb", `unknown verb: ${verb}`);
						}
					}
					newline = socket.data.buffer.indexOf("\n");
				}
			},
		},
	});
	return { state, requests, stop: () => listener.stop(true) };
}

async function runBaseGatewayUpdate(
	options: { terminalDeliveriesUnsettled?: boolean; supportsTerminalDeliveries?: boolean } = {},
) {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);
	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");
	const socketPath = join(home, "gateway.sock");
	const gateway = await startBaseGatewayServer(socketPath, options);
	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	let gatewayLease: Lease | undefined;
	let brokerRunning = true;
	const commands: string[][] = [];
	let gatewayReceiptAtRestart: Awaited<ReturnType<typeof readRestartReceipt>>;
	let clock = Date.now();
	try {
		const receipt = await runRestartStack({
			home,
			id: "update-base-gateway-to-head-cli",
			trigger: "update",
			platform: "linux",
			uid: 1000,
			binDir,
			gatewaySocketPath: socketPath,
			env: { ...process.env, HOME: home },
			unitDir: join(home, "systemd", "user"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-broker.service")) {
					brokerRunning = false;
					gateway.state.brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command[0] === "systemctl" && command.includes("start") && command.includes("gajaeway-broker.service")) {
					brokerLease = await acquireLease(home, "broker");
					brokerRunning = true;
					gateway.state.brokerRunning = true;
					if (options.terminalDeliveriesUnsettled) gateway.state.terminalDeliveriesSettled = false;
					return 0;
				}
				if (command[0] === "systemctl" && command.includes("restart") && command.includes("gajaeway-gateway.service")) {
					gateway.state.gatewayRestarted = true;
					gatewayReceiptAtRestart = await readRestartReceipt(home);
					gatewayLease = await acquireLease(home, "gateway");
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayLease === undefined ? STOPPED : { pid: process.pid };
				return STOPPED;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.gateway",
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms) => {
				clock += ms;
			},
			binaryModifiedAt: async () => clock - 10_000,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			cycleProbe: async () => ({ phase: "idle", gates: [] }),
		});
		const cleanupAll = async () => {
			gateway.stop();
			await brokerLease?.release();
			await gatewayLease?.release();
			await cleanup();
		};
		return { receipt, commands, gateway, gatewayReceiptAtRestart, cleanup: cleanupAll, home };
	} catch (error) {
		gateway.stop();
		await brokerLease?.release();
		await gatewayLease?.release();
		await cleanup();
		throw error;
	}
}

test("legacy-gateway-to-head-CLI update falls back to prepare terminal-delivery barrier and completes the gateway restart", async () => {
	const fixture = await runBaseGatewayUpdate({ supportsTerminalDeliveries: false });
	try {
		const { receipt, commands, gateway, gatewayReceiptAtRestart } = fixture;
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		const terminalDeliveriesIndex = gateway.requests.findIndex(
			(request) => request.verb === "gateway.restart.terminalDeliveries",
		);
		expect(terminalDeliveriesIndex).toBeGreaterThanOrEqual(0);
		const fallbackPrepare = gateway.requests
			.slice(terminalDeliveriesIndex + 1)
			.find((request) => request.verb === "gateway.restart.prepare" && !request.gatewayRestarted);
		expect(fallbackPrepare).toBeDefined();
		expect(fallbackPrepare?.brokerRunning).toBe(true);
		expect(fallbackPrepare?.gatewayRestarted).toBe(false);
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		expect(commands).toContainEqual(["systemctl", "--user", "restart", "gajaeway-gateway.service"]);
		expect(gatewayStep?.result).toBe("ok");
		expect(gatewayReceiptAtRestart?.state).toBe("running");
		expect(gatewayReceiptAtRestart?.drainPrepared).toBe(true);
		expect(receipt.state).toBe("ok");
		expect(receipt.drainReleasePending).toBeUndefined();
		expect(
			gateway.requests.some((request) => request.verb === "gateway.restart.cancel" && request.gatewayRestarted),
		).toBe(true);
		expect(
			gateway.requests.some((request) => request.verb === "gateway.restart.cancel" && !request.gatewayRestarted),
		).toBe(false);
	} finally {
		await fixture.cleanup();
	}
});

test("legacy-gateway-to-head-CLI update fails closed when the fallback prepare terminal-delivery barrier is unsettled", async () => {
	const fixture = await runBaseGatewayUpdate({ terminalDeliveriesUnsettled: true, supportsTerminalDeliveries: false });
	try {
		const { receipt, commands, gateway } = fixture;
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		const adapterStep = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toContain("terminal delivery acknowledgement was not confirmed");
		const terminalDeliveriesIndex = gateway.requests.findIndex(
			(request) => request.verb === "gateway.restart.terminalDeliveries",
		);
		expect(terminalDeliveriesIndex).toBeGreaterThanOrEqual(0);
		const fallbackPrepare = gateway.requests
			.slice(terminalDeliveriesIndex + 1)
			.find((request) => request.verb === "gateway.restart.prepare" && !request.gatewayRestarted);
		expect(fallbackPrepare?.terminalDeliveriesSettled).toBe(false);
		expect(commands).not.toContainEqual(["systemctl", "--user", "restart", "gajaeway-gateway.service"]);
		expect(gatewayStep?.result).toBe("failed");
		expect(gatewayStep?.detail).toContain("terminal delivery acknowledgement was not confirmed");
		expect(adapterStep?.result).toBe("skipped");
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.drainReleasePending).toBeUndefined();
	} finally {
		await fixture.cleanup();
	}
});

test("base-gateway-to-head-CLI update uses the terminalDeliveries RPC directly without the prepare fallback", async () => {
	const fixture = await runBaseGatewayUpdate();
	try {
		const { receipt, gateway, gatewayReceiptAtRestart } = fixture;
		const terminalDeliveriesIndex = gateway.requests.findIndex(
			(request) => request.verb === "gateway.restart.terminalDeliveries",
		);
		expect(terminalDeliveriesIndex).toBeGreaterThanOrEqual(0);
		const prepareAfter = gateway.requests
			.slice(terminalDeliveriesIndex + 1)
			.find((request) => request.verb === "gateway.restart.prepare" && !request.gatewayRestarted);
		expect(prepareAfter).toBeUndefined();
		expect(gatewayReceiptAtRestart?.state).toBe("running");
		expect(receipt.state).toBe("ok");
		expect(receipt.drainReleasePending).toBeUndefined();
		expect(
			gateway.requests.some((request) => request.verb === "gateway.restart.cancel" && request.gatewayRestarted),
		).toBe(true);
	} finally {
		await fixture.cleanup();
	}
});

test("recoverRestartStack accepts a failed receipt with a pending drain release", async () => {
	const { home, cleanup } = await tempHome();
	try {
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: "failed-pending-release",
				trigger: "update",
				state: "failed",
				drainPrepared: true,
				drainReleasePending: true,
				platform: "darwin",
				requestedAt: new Date().toISOString(),
				steps: [],
			}),
		);
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
		expect(recovered.drainReleasePending).toBeUndefined();
		expect((await readRestartReceipt(home))?.drainReleasePending).toBeUndefined();
	} finally {
		await cleanup();
	}
});

test("recoverRestartStack accepts an interrupted receipt whose drain was already released", async () => {
	const { home, cleanup } = await tempHome();
	const socketPath = join(home, "gateway.sock");
	const gateway = await startBaseGatewayServer(socketPath, { cancelConfirmed: false });
	try {
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: "running-released-drain",
				trigger: "update",
				state: "running",
				drainPrepared: true,
				drainReleased: true,
				platform: "darwin",
				requestedAt: new Date().toISOString(),
				steps: [],
			}),
		);
		const recovered = await recoverRestartStack({
			home,
			gatewaySocketPath: socketPath,
			confirmServiceManagerSettled: true,
		});
		expect(recovered.state).toBe("failed");
		expect(recovered.drainReleased).toBe(true);
	} finally {
		gateway.stop();
		await cleanup();
	}
});

test("an unconfirmed replacement drain cancellation stays recovery-eligible", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	let hostClosed = false;
	const closeHost = async () => {
		if (hostClosed) return;
		hostClosed = true;
		await host.close();
	};
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "unconfirmed-replacement-release",
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach")
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							throw new Error("gateway did not confirm restart-drain cancellation");
						},
						close: async () => {},
					};
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {},
					close: async () => {},
				};
			},
		});
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.drainReleased).toBeUndefined();
		expect(receipt.detail).toContain("restart drain reattachment failed");
		await closeHost();
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
	} finally {
		await closeHost();
		await cleanup();
	}
});

test("a missing launchd job after failed bootout with a positively stopped probe keeps the recovery fence before provision", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[] = [];
	try {
		const receipt = await runRestartStack({
			home,
			id: "unconfirmed-stop",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async () => STOPPED,
			runner: async (command) => {
				commands.push(command[1] ?? "");
				return 3;
			},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					if (commands.includes("bootout")) throw new Error("drain rejected before provision");
				},
				cancel: async () => {},
				close: async () => {},
			}),
		});
		expect(commands).toEqual(["bootout"]);
		expect(receipt.state).toBe("indeterminate");
		const broker = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(broker?.detail).toContain("drain rejected before provision");
		expect(broker?.brokerRecoveryState).toBe("recovery_required");
	} finally {
		await cleanup();
	}
});

test.each([
	"darwin",
	"linux",
] as const)("%s update broker verification failure preserves the pin and recovery fence", async (platform) => {
	const { home, cleanup } = await tempHome();
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";
	const gjcPrefix = join(home, "gjc");
	for (const version of [oldVersion, newVersion]) await mkdir(join(gjcPrefix, version), { recursive: true });
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");
	let clock = Date.now();
	const commands: string[][] = [];
	let stopped = false;
	let brokerRunning = true;
	let gatewayRunning = true;
	let cancelled = false;
	let assertions = 0;
	let gatewayLease: Lease | undefined;
	try {
		const receipt = await runRestartStack({
			home,
			id: `${platform}-broker-verification-failure`,
			trigger: "update",
			platform,
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			unitDir: join(home, "units"),
			gjcVersionToPinAfterBrokerRestart: newVersion,
			now: () => clock,
			sleep: async (ms) => {
				clock += ms;
			},
			verifyTimeoutMs: 10,
			pollMs: 10,
			binaryModifiedAt: async () => DEPLOYED_AT,
			isServiceInstalled: async () => true,
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return { pid: process.pid };
			},
			runner: async (command) => {
				commands.push([...command]);
				const stopGateway =
					(platform === "darwin" && command[1] === "bootout" && command.at(-1)?.endsWith("/dev.gajaeway.gateway")) ||
					(platform === "linux" && command.includes("stop") && command.includes("gajaeway-gateway.service"));
				if (stopGateway) {
					gatewayRunning = false;
					return 0;
				}
				const stopBroker =
					(platform === "darwin" && command[1] === "bootout" && command.at(-1)?.endsWith("/dev.gajaeway.broker")) ||
					(platform === "linux" && command.includes("stop") && command.includes("gajaeway-broker.service"));
				if (stopBroker) {
					stopped = true;
					brokerRunning = false;
					return 0;
				}
				const startBroker =
					(platform === "darwin" && command[1] === "bootstrap") ||
					(platform === "linux" && command.includes("start") && command.includes("gajaeway-broker.service"));
				if (startBroker) brokerRunning = true;
				return 0;
			},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					assertions++;
					if (stopped) throw new Error("must not assert before broker verification");
				},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {},
			}),
		});
		expect(commands).toHaveLength(4);
		expect(commands[1]).toContain("provision");
		expect(commands[2]?.[platform === "linux" ? 2 : 1]).toBe(platform === "linux" ? "start" : "bootstrap");
		expect(commands[3]).toEqual(
			platform === "linux"
				? ["systemctl", "--user", "stop", "gajaeway-gateway.service"]
				: ["launchctl", "bootout", "gui/501/dev.gajaeway.gateway"],
		);
		expect(assertions).toBe(1);
		expect(brokerRunning).toBe(true);
		expect(gatewayRunning).toBe(false);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("unverified gateway stopped");
		expect(receipt.steps[0]?.result).toBe("stale");
		expect(receipt.steps[0]?.detail).toContain("no lease owner after restart");
		expect(receipt.steps[0]?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(await readlink(currentLink)).toBe(newVersion);
		expect(cancelled).toBe(false);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
		// Manager settlement alone cannot prove that a still-running old gateway
		// can safely resume against the replacement broker and pin.
		gatewayLease = await acquireLease(home, "gateway");
		await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
			"full-stack broker recovery requires stopping the unverified gateway",
		);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await gatewayLease?.release();
		await cleanup();
	}
});

test("a timed-out update broker start after stop retains the drain and persists the restart fence", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[] = [];
	let stopped = false;
	let brokerRunning = true;
	let gatewayRunning = true;
	let offlineAssertActiveCalls = 0;
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "update-broker-start-timeout",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			commandTimeoutMs: 20,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			runner: async (command, options) => {
				commands.push(command[1] ?? "");
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) {
						gatewayRunning = false;
						return 0;
					}
					stopped = true;
					brokerRunning = false;
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[1] !== "bootstrap") return 0;
				const signal = options?.signal;
				if (!signal) throw new Error("missing broker start timeout signal");
				return new Promise<number>((_, reject) => {
					signal.addEventListener("abort", () => reject(signal.reason), { once: true });
				});
			},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					if (stopped) {
						offlineAssertActiveCalls++;
						throw new Error("broker-dependent drain assertion must not run while the broker is stopped");
					}
				},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(commands).toEqual(["bootout", "broker-agent", "bootstrap", "bootout"]);
		expect(gatewayRunning).toBe(false);
		expect(offlineAssertActiveCalls).toBe(0);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("launchd operation could not be confirmed");
		expect(receipt.detail).toContain("old gateway drain retained");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).toContain("unverified gateway stopped");
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		const persisted = await readRestartReceipt(home);
		expect(persisted?.state).toBe("indeterminate");
		expect(persisted?.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBe(
			"recovery_required",
		);
	} finally {
		await cleanup();
	}
});

test("a timed-out broker operation superseded by an owner restart does not fail-closed the gateway", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	const drainController = new AbortController();
	let brokerRunning = true;
	let gatewayRunning = true;
	let offlineAssertActiveCalls = 0;
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "update-broker-timeout-superseded",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			commandTimeoutMs: 20,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			runner: async (command, options) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) {
						gatewayRunning = false;
						return 0;
					}
					brokerRunning = false;
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[1] !== "bootstrap") return 0;
				const signal = options?.signal;
				if (!signal) throw new Error("missing broker start timeout signal");
				return new Promise<number>((_, reject) => {
					signal.addEventListener(
						"abort",
						() => {
							drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
							reject(signal.reason);
						},
						{ once: true },
					);
				});
			},
			prepareRestartDrain: async () => ({
				superseded: drainController.signal,
				assertActive: async () => {
					if (!brokerRunning) {
						offlineAssertActiveCalls++;
						throw new Error("broker-dependent drain assertion must not run while the broker is stopped");
					}
				},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(commands.map((command) => command[1])).toEqual(["bootout", "broker-agent", "bootstrap"]);
		expect(gatewayRunning).toBe(true);
		expect(offlineAssertActiveCalls).toBe(0);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("launchd operation could not be confirmed");
		expect(receipt.detail).toContain("old gateway drain retained");
		expect(receipt.detail).toContain("full-stack operator recovery");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await cleanup();
	}
});

test.each([
	"stop",
	"provision",
	"start",
])("acknowledged settled supersession during broker %s retains recovery evidence", async (phase) => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	const drainController = new AbortController();
	let brokerLease: Lease | undefined;
	let brokerRunning = true;
	let drainCancelled = false;
	let drainClosed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: `update-superseded-${phase}`,
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					if (phase === "stop")
						drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
					return 0;
				}
				if (command.includes("provision")) {
					if (phase === "provision")
						drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
					return 0;
				}
				if (command[1] === "bootstrap") {
					if (phase === "start")
						drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
					brokerLease = await acquireLease(home, "broker");
					brokerRunning = true;
					return 0;
				}
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" && brokerRunning ? { pid: process.pid } : STOPPED),
			isServiceInstalled: async () => true,
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 1_000,
			sleep: async () => {},
			prepareRestartDrain: async () => ({
				superseded: drainController.signal,
				assertActive: async () => {
					if (!brokerRunning)
						throw new Error("broker-dependent drain assertion must not run while the broker is stopped");
				},
				cancel: async (options) => {
					expect(options).toEqual({ transferOnly: true });
					drainCancelled = true;
				},
				close: async () => {
					drainClosed = true;
				},
			}),
		});
		expect(commands.map((command) => command[1])).toEqual(
			phase === "stop"
				? ["bootout"]
				: phase === "provision"
					? ["bootout", "broker-agent"]
					: ["bootout", "broker-agent", "bootstrap"],
		);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("superseded");
		expect(receipt.detail).toContain("handed off to an owner restart");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("superseded");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(drainCancelled).toBe(true);
		expect(drainClosed).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("Linux update restart restarts the full configured stack without broker-down drain assertions", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.20.0";
	for (const version of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, version, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${version}`);
	}
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");

	let clock = Date.now();
	let brokerRunning = true;
	const commands: string[][] = [];
	const leases = new Map<LeaseName, Lease>();
	const pids = new Map<string, number>();
	for (const spec of serviceSpecs()) pids.set(spec.label, spec.id === "admin" ? 7000 : process.pid);
	let offlineAssertActiveCalls = 0;
	let activeAssertActiveCalls = 0;
	let originalCancelled = false;
	let replacementCancelled = false;
	let reattachAttempts = 0;
	try {
		const receipt = await runRestartStack({
			home,
			id: "linux-update-full-stack",
			trigger: "update",
			platform: "linux",
			uid: 1000,
			binDir,
			gjcVersionToPinAfterBrokerRestart: newVersion,
			env: { ...process.env, HOME: home },
			unitDir: join(home, "units"),
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms) => {
				clock += ms;
			},
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			cycleProbe: async () => ({ phase: "idle", gates: [] }),
			isServiceInstalled: async () => true,
			probe: async (label) => {
				const pid = pids.get(label);
				return pid === undefined ? STOPPED : { pid };
			},
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					reattachAttempts++;
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							replacementCancelled = true;
						},
						close: async () => {},
					};
				}
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {
						if (!brokerRunning) {
							offlineAssertActiveCalls++;
							throw new Error("broker-dependent drain assertion must not run while the broker is stopped");
						}
						activeAssertActiveCalls++;
					},
					cancel: async () => {
						originalCancelled = true;
					},
					close: async () => {},
				};
			},
			runner: async (command) => {
				commands.push([...command]);
				if (command.includes("provision")) return 0;
				if (command[0] === "systemctl" && command[1] === "--user" && command[2] === "stop") {
					brokerRunning = false;
					await leases.get("broker")?.release();
					leases.delete("broker");
					return 0;
				}
				if (command[0] === "systemctl" && command[1] === "--user" && command[2] === "start") {
					expect(await readlink(currentLink)).toBe(newVersion);
					leases.set("broker", await acquireLease(home, "broker"));
					brokerRunning = true;
					return 0;
				}
				if (
					command[0] === "systemctl" &&
					command[1] === "--user" &&
					command[2] === "restart" &&
					command[3] === "gajaeway-gateway.service"
				) {
					for (const spec of serviceSpecs()) {
						if (spec.id === "broker") continue;
						const leaseName = LEASES[spec.id];
						if (leaseName !== undefined) {
							await leases.get(leaseName)?.release();
							leases.set(leaseName, await acquireLease(home, leaseName));
						}
						if (spec.id === "admin") pids.set(spec.label, (pids.get(spec.label) ?? 0) + 1);
					}
					return 0;
				}
				throw new Error(`unexpected command: ${command.join(" ")}`);
			},
		});
		expect(commands.map((command) => command.join(" "))).toEqual([
			"systemctl --user stop gajaeway-broker.service",
			`${join(binDir, "gajaeway-gateway")} broker-agent provision --mode update --lease-wait-ms 35000`,
			"systemctl --user start gajaeway-broker.service",
			"systemctl --user restart gajaeway-gateway.service",
		]);
		expect(receipt.state).toBe("ok");
		expect(receipt.steps.map((step) => step.label)).toEqual(restartOrder("linux").map((spec) => spec.label));
		expect(receipt.steps.every((step) => step.result === "ok")).toBe(true);
		expect(offlineAssertActiveCalls).toBe(0);
		// The old gateway's drain is asserted exactly once before the broker stop.
		// After a successful stop there are no full drain RPCs while the outage
		// interval runs, including after broker verification and gateway restart.
		expect(activeAssertActiveCalls).toBe(1);
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
		expect(originalCancelled).toBe(false);
		expect(replacementCancelled).toBe(true);
		expect(reattachAttempts).toBe(1);
		expect(await readlink(currentLink)).toBe(newVersion);
	} finally {
		for (const lease of leases.values()) await lease.release();
		await cleanup();
	}
});

test.each([
	"darwin",
	"linux",
] as const)("%s update broker start failure after stop stops the old gateway and records recovery_required", async (platform) => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	let brokerLease: Lease | undefined;
	let brokerRunning = true;
	let gatewayRunning = true;
	let offlineAssertActiveCalls = 0;
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: `${platform}-update-start-fails`,
			trigger: "update",
			platform,
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			unitDir: join(home, "units"),
			runner: async (command) => {
				commands.push([...command]);
				const stopGateway =
					(platform === "darwin" && command[1] === "bootout" && command.at(-1)?.endsWith("/dev.gajaeway.gateway")) ||
					(platform === "linux" && command.includes("stop") && command.includes("gajaeway-gateway.service"));
				if (stopGateway) {
					gatewayRunning = false;
					return 0;
				}
				const stopBroker =
					(platform === "darwin" && command[1] === "bootout" && command.at(-1)?.endsWith("/dev.gajaeway.broker")) ||
					(platform === "linux" && command.includes("stop") && command.includes("gajaeway-broker.service"));
				if (stopBroker) {
					brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) return 0;
				const startBroker =
					(platform === "darwin" && command[1] === "bootstrap") ||
					(platform === "linux" && command.includes("start") && command.includes("gajaeway-broker.service"));
				if (startBroker) return 127;
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 100,
			sleep: async () => {},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					if (!brokerRunning) {
						offlineAssertActiveCalls++;
						throw new Error("broker-dependent drain assertion must not run while the broker is stopped");
					}
				},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(commands).toEqual([
			platform === "linux"
				? ["systemctl", "--user", "stop", "gajaeway-broker.service"]
				: ["launchctl", "bootout", "gui/501/dev.gajaeway.broker"],
			[join(BIN_DIR, "gajaeway-gateway"), "broker-agent", "provision", "--mode", "update", "--lease-wait-ms", "35000"],
			platform === "linux"
				? ["systemctl", "--user", "start", "gajaeway-broker.service"]
				: ["launchctl", "bootstrap", "gui/501", join(home, "agents", "dev.gajaeway.broker.plist")],
			platform === "linux"
				? ["systemctl", "--user", "stop", "gajaeway-gateway.service"]
				: ["launchctl", "bootout", "gui/501/dev.gajaeway.gateway"],
		]);
		expect(gatewayRunning).toBe(false);
		expect(brokerRunning).toBe(false);
		expect(offlineAssertActiveCalls).toBe(0);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("exited with status 127");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).toContain("unverified gateway stopped");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toContain("exited with status 127");
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test.each([
	false,
	true,
])("a fail-closed gateway stop refusal attempts broker shutdown (broker refuses=%s)", async (brokerStopRefused) => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	let clock = Date.now();
	let brokerRunning = true;
	const gatewayRunning = true;
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "update-gateway-stop-refused",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) throw new Error("gateway bootout refused");
					if (brokerStopRefused && commands.length > 1) throw new Error("broker bootout refused");
					brokerRunning = false;
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[1] === "bootstrap") {
					brokerRunning = true;
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			isServiceInstalled: async () => true,
			binaryModifiedAt: async () => DEPLOYED_AT,
			now: () => clock,
			monotonicNow: () => clock,
			verifyTimeoutMs: 10,
			pollMs: 10,
			sleep: async (ms: number) => {
				clock += ms;
			},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(commands.map((command) => command[1])).toEqual([
			"bootout",
			"broker-agent",
			"bootstrap",
			"bootout",
			"bootout",
		]);
		expect(commands[3]).toEqual(["launchctl", "bootout", "gui/501/dev.gajaeway.gateway"]);
		expect(commands[4]).toEqual(["launchctl", "bootout", "gui/501/dev.gajaeway.broker"]);
		expect(brokerRunning).toBe(brokerStopRefused);
		expect(gatewayRunning).toBe(true);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("no lease owner after restart");
		expect(receipt.detail).toContain("gateway bootout refused");
		expect(receipt.detail).toContain("fail-closed gateway stop did not verify");
		if (brokerStopRefused) {
			expect(receipt.detail).toContain("fail-closed broker stop did not verify: broker bootout refused");
			expect(receipt.detail).not.toContain("replacement broker stopped");
		} else {
			expect(receipt.detail).toContain("replacement broker stopped");
		}
		expect(receipt.detail).not.toContain("unverified gateway stopped");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await cleanup();
	}
});

test.each([
	"deadline",
	"rpc",
])("update restart completes the full stack without post-return drain assertions (%s refusal)", async (refusal) => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const commands: string[][] = [];
	let brokerRunning = true;
	let brokerStopped = false;
	let brokerRestarted = false;
	let offlineAssertActiveCalls = 0;
	let activeAssertActiveCalls = 0;
	let postReturnAssertActiveCalls = 0;
	let originalCancelled = false;
	let replacementCancelled = false;
	let reattachAttempts = 0;
	let closed = 0;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "update-post-return-refusal",
			trigger: "update",
			binDir: BIN_DIR,
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					reattachAttempts++;
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							replacementCancelled = true;
						},
						close: async () => {},
					};
				}
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {
						if (brokerStopped && !brokerRestarted) {
							offlineAssertActiveCalls++;
							throw new Error("broker-dependent drain assertion timed out while the broker was stopped");
						}
						if (brokerRestarted) {
							postReturnAssertActiveCalls++;
							if (refusal === "rpc")
								throw new ProtocolError("verb_failed", "restart drain is being superseded by an owner restart");
							throw new Error("persona turn delivery was not confirmed before the restart drain deadline");
						}
						activeAssertActiveCalls++;
					},
					cancel: async () => {
						originalCancelled = true;
					},
					close: async () => {
						closed++;
					},
				};
			},
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) return 0;
					brokerRunning = false;
					brokerStopped = true;
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[1] === "bootstrap") {
					brokerRunning = true;
					brokerRestarted = true;
					return await host.options.runner(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
				}
				return await host.options.runner(command);
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker" && !brokerRunning) return STOPPED;
				return await host.options.probe(label);
			},
		});
		expect(commands.slice(0, 3).map((command) => command[1])).toEqual(["bootout", "broker-agent", "bootstrap"]);
		expect(commands.slice(3).map((command) => command.at(-1))).toEqual(
			restartOrder("darwin")
				.slice(1)
				.map((spec) => `gui/501/${spec.label}`),
		);
		expect(offlineAssertActiveCalls).toBe(0);
		expect(activeAssertActiveCalls).toBe(1);
		expect(postReturnAssertActiveCalls).toBe(0);
		expect(receipt.state).toBe("ok");
		expect(receipt.steps.every((step) => step.result === "ok")).toBe(true);
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
		expect(receipt.detail ?? "").not.toContain("persona turn delivery was not confirmed");
		expect(receipt.detail ?? "").not.toContain("superseded");
		expect(originalCancelled).toBe(false);
		expect(replacementCancelled).toBe(true);
		expect(reattachAttempts).toBe(1);
		expect(closed).toBe(1);
		expect((await readRestartReceipt(home))?.state).toBe("ok");
	} finally {
		await host.close();
		await cleanup();
	}
});

test.each([
	4,
	5,
	"spawn",
] as const)("provision failure %s after successful stop retains the old gateway drain fence", async (failure) => {
	const { home, cleanup } = await tempHome();
	const commands: string[] = [];
	let brokerLease: Lease | undefined;
	let brokerRunning = true;
	let gatewayRunning = true;
	let offlineAssertActiveCalls = 0;
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "update-provision-failure",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push(command[1] ?? "");
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) {
						gatewayRunning = false;
						return 0;
					}
					brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) {
					if (failure === "spawn") throw new Error("provision command failed: subprocess error");
					return failure;
				}
				if (command[1] === "bootstrap") {
					brokerRunning = true;
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 100,
			sleep: async () => {},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					if (!brokerRunning) {
						offlineAssertActiveCalls++;
						throw new Error("broker-dependent drain assertion must not run while the broker is stopped");
					}
				},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(commands).toEqual(["bootout", "broker-agent", "bootout"]);
		expect(gatewayRunning).toBe(false);
		expect(offlineAssertActiveCalls).toBe(0);
		expect(receipt.state).toBe("indeterminate");
		const failureDetail =
			failure === "spawn"
				? "provision command failed"
				: failure === 4
					? "broker_agent_unrecoverable"
					: "unexpected status 5";
		expect(receipt.detail).toContain(failureDetail);
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).toContain("unverified gateway stopped");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toContain(failureDetail);
		if (typeof failure === "number") expect(brokerStep?.agentSync?.exitStatus).toBe(failure);
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("Darwin failed bootout with a positively stopped broker and provision exit 4 persists recovery_required and retains the drain", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	let brokerRunning = true;
	let gatewayLease: Lease | undefined;
	let activeAssertions = 0;
	let cancelled = false;
	let closed = 0;
	const baseOptions = {
		home,
		trigger: "update" as const,
		platform: "darwin" as const,
		uid: 501,
		binDir: BIN_DIR,
		env: { ...process.env, HOME: home },
		launchAgentsDir: join(home, "agents"),
		runner: async (command: readonly string[]) => {
			commands.push([...command]);
			if (command[1] === "bootout") {
				if (command.at(-1)?.endsWith("/dev.gajaeway.gateway"))
					throw new Error("must not stop the old gateway without accepted stop evidence");
				if (command.at(-1)?.endsWith("/dev.gajaeway.broker")) {
					brokerRunning = false;
					return 3;
				}
			}
			if (command.includes("provision")) return 4;
			if (command[1] === "bootstrap") throw new Error("must not bootstrap an unrecoverable broker");
			return 0;
		},
		probe: async (label: string) =>
			label === "dev.gajaeway.broker" ? (brokerRunning ? { pid: process.pid } : STOPPED) : { pid: process.pid },
		isServiceInstalled: async (label: string) => label === "dev.gajaeway.broker",
		prepareRestartDrain: async () => ({
			superseded: new AbortController().signal,
			assertActive: async () => {
				activeAssertions++;
			},
			cancel: async () => {
				cancelled = true;
			},
			close: async () => {
				closed++;
			},
		}),
	};
	try {
		const receipt = await runRestartStack({ ...baseOptions, id: "darwin-stopped-bootout-provision-4" });
		expect(commands).toEqual([
			["launchctl", "bootout", "gui/501/dev.gajaeway.broker"],
			[join(BIN_DIR, "gajaeway-gateway"), "broker-agent", "provision", "--mode", "update", "--lease-wait-ms", "35000"],
		]);
		expect(activeAssertions).toBe(2);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.drainPrepared).toBe(true);
		expect(receipt.drainReleasePending).toBeUndefined();
		expect(receipt.detail).toContain("broker left stopped: broker_agent_unrecoverable");
		expect(receipt.detail).toContain("old gateway drain retained");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).not.toContain("unverified gateway stopped");
		expect(receipt.detail).not.toContain("replacement broker stopped");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.exitStatus).toBe(4);
		expect(brokerStep?.agentSync?.exitStatus).toBe(4);
		expect(brokerStep?.agentSync?.error).toBe("broker_agent_unrecoverable");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toContain("broker_agent_unrecoverable");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(cancelled).toBe(false);
		expect(closed).toBe(1);
		const persisted = await readRestartReceipt(home);
		expect(persisted).toEqual(receipt);
		expect(persisted?.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBe(
			"recovery_required",
		);

		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(runRestartStack({ ...baseOptions, id: "would-overwrite-unrecoverable" })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		expect(await readRestartReceipt(home)).toEqual(receipt);

		gatewayLease = await acquireLease(home, "gateway");
		await expect(recoverRestartStack({ home, confirmServiceManagerSettled: false })).rejects.toThrow(
			"restart-stack recovery requires --confirm-service-manager-settled",
		);
		await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
			"full-stack broker recovery requires stopping the unverified gateway",
		);
		expect(await readRestartReceipt(home)).toEqual(receipt);
		await gatewayLease.release();
		gatewayLease = undefined;
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
		expect(recovered.detail).toContain("operator recovered");
		expect(recovered.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
		expect((await readRestartReceipt(home))?.state).toBe("failed");
	} finally {
		await gatewayLease?.release();
		await cleanup();
	}
});

for (const failedService of ["adapter-discord", "admin", "gateway"]) {
	for (const failure of ["command", "verification"]) {
		test(`update ${failedService} ${failure} failure ${failedService === "gateway" ? "stops the failed gateway" : "continues the remaining stack"}`, async () => {
			const { home, cleanup } = await tempHome();
			const label = `dev.gajaeway.${failedService}`;
			const host = await fakeHost({
				home,
				...(failure === "command" ? { fail: label } : { stuck: new Set([label]) }),
			});
			const oldVersion = "0.19.0";
			const newVersion = "0.21.0";
			const gjcPrefix = join(home, "gjc");
			for (const version of [oldVersion, newVersion]) await mkdir(join(gjcPrefix, version), { recursive: true });
			const currentLink = join(gjcPrefix, "current");
			await symlink(oldVersion, currentLink, "dir");
			let gatewayRunning = true;
			let gatewayStopCommands = 0;
			let cancelled = false;
			try {
				const receipt = await runRestartStack({
					...host.options,
					id: `update-${failedService}-${failure}-failure`,
					trigger: "update",
					// Lease timestamps use the real clock. A failed virtual-time probe
					// must not put subsequent restart issue times ahead of those leases.
					now: Date.now,
					sleep: async (ms) => {
						await Bun.sleep(ms);
					},
					verifyTimeoutMs: 30,
					pollMs: 5,
					gjcVersionToPinAfterBrokerRestart: newVersion,
					runner: async (command) => {
						if (command[1] === "bootout") {
							if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) {
								gatewayStopCommands++;
								gatewayRunning = false;
								return 0;
							}
							return 0;
						}
						if (command.includes("provision")) return 0;
						if (command[1] === "bootstrap")
							return host.options.runner(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
						return host.options.runner(command);
					},
					probe: async (candidate) => {
						if (candidate === "dev.gajaeway.gateway" && !gatewayRunning) return STOPPED;
						return await host.options.probe(candidate);
					},
					prepareRestartDrain: async () => ({
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							cancelled = true;
						},
						close: async () => {},
					}),
				});
				expect(receipt.state).toBe("indeterminate");
				expect(receipt.detail).toContain("full-stack operator recovery");
				expect(receipt.steps[0]?.result).toBe("ok");
				expect(receipt.steps[0]?.brokerRecoveryState).toBe("recovery_required");
				const failedStep = receipt.steps.find((step) => step.label === label);
				expect(failedStep?.result).toBe(failure === "command" ? "failed" : "stale");
				if (failure === "command") expect(failedStep?.detail).toContain("exited with status 3");
				expect(receipt.detail).toContain(failedStep?.detail ?? "missing failure detail");
				const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
				if (failedService === "gateway") {
					expect(gatewayStep?.result).not.toBe("ok");
					expect(gatewayStopCommands).toBe(1);
					expect(gatewayRunning).toBe(false);
					expect(receipt.detail).toContain("unverified gateway stopped");
				} else {
					expect(gatewayStep?.result).toBe("ok");
					expect(gatewayStopCommands).toBe(0);
					expect(receipt.steps.filter((step) => step.label !== label).every((step) => step.result === "ok")).toBe(true);
				}
				expect(cancelled).toBe(false);
				expect(await readlink(currentLink)).toBe(newVersion);
				expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
			} finally {
				await host.close();
				await cleanup();
			}
		});
	}
}

test.each([
	"adapter-discord",
	"adapter-slack",
	"adapter-telegram",
	"admin",
])("Linux update %s verification failure is not a coherent full-stack success", async (service) => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, platform: "linux" });
	const label = `dev.gajaeway.${service}`;
	let gatewayRestarted = false;
	let replacementReleased = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: `linux-update-${service}-verification-failure`,
			trigger: "update",
			runner: async (command) => {
				if (command.includes("stop") || command.includes("provision")) return 0;
				if (command.includes("start"))
					return host.options.runner(["systemctl", "--user", "restart", "gajaeway-broker.service"]);
				if (command.includes("gajaeway-gateway.service")) gatewayRestarted = true;
				return host.options.runner(command);
			},
			probe: async (candidate) => {
				if (gatewayRestarted && candidate === label) return service === "admin" ? { pid: 7000 } : STOPPED;
				return host.options.probe(candidate);
			},
			prepareRestartDrain: async (_path, _id, _trigger, options) => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {
					if (options?.mode === "reattach") replacementReleased = true;
				},
				close: async () => {},
			}),
		});
		expect(receipt.state).toBe(service === "admin" ? "stale" : "failed");
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.gateway")?.result).toBe("ok");
		const failedStep = receipt.steps.find((step) => step.label === label);
		expect(failedStep?.result).toBe(service === "admin" ? "stale" : "failed");
		expect(receipt.detail).toContain(failedStep?.detail ?? "missing failure detail");
		expect(receipt.steps.filter((step) => step.label !== label).every((step) => step.result === "ok")).toBe(true);
		expect(replacementReleased).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe(receipt.state);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("provision spawn error after successful stop retains the old gateway drain fence", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[] = [];
	let brokerRunning = true;
	let gatewayRunning = true;
	let offlineAssertActiveCalls = 0;
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "update-provision-spawn-error",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push(command[1] ?? "");
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) {
						gatewayRunning = false;
						return 0;
					}
					brokerRunning = false;
					return 0;
				}
				if (command.includes("provision")) throw new Error("command failed: ENOENT - cannot spawn process");
				if (command[1] === "bootstrap") {
					brokerRunning = true;
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 100,
			sleep: async () => {},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					if (!brokerRunning) {
						offlineAssertActiveCalls++;
						throw new Error("broker-dependent drain assertion must not run while the broker is stopped");
					}
				},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(commands).toEqual(["bootout", "broker-agent", "bootout"]);
		expect(gatewayRunning).toBe(false);
		expect(offlineAssertActiveCalls).toBe(0);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("ENOENT");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).toContain("unverified gateway stopped");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toContain("ENOENT");
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await cleanup();
	}
});

test("supersession after broker verification transfers the fence and skips the gateway", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	const drainController = new AbortController();
	let brokerLease: Lease | undefined;
	let brokerRunning = true;
	let drainCancelled = false;
	let drainClosed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "update-superseded-after-verification",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(home, "broker");
					brokerRunning = true;
					return 0;
				}
				if (command.at(-1)?.includes("dev.gajaeway.adapter-discord"))
					drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" && !brokerRunning ? STOPPED : { pid: process.pid }),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.adapter-discord",
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 1_000,
			pollMs: 100,
			sleep: async () => {},
			prepareRestartDrain: async () => ({
				superseded: drainController.signal,
				assertActive: async () => {
					if (!brokerRunning)
						throw new Error("broker-dependent drain assertion must not run while the broker is stopped");
				},
				cancel: async (options) => {
					expect(options).toEqual({ transferOnly: true });
					drainCancelled = true;
				},
				close: async () => {
					drainClosed = true;
				},
			}),
		});
		expect(commands.map((command) => command[1])).toEqual(["bootout", "broker-agent", "bootstrap", "kickstart"]);
		expect(commands.some((command) => command.at(-1)?.includes("dev.gajaeway.gateway"))).toBe(false);
		expect(commands.filter((command) => command[1] === "bootout")).toHaveLength(1);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("superseded");
		expect(receipt.detail).toContain("handed off to an owner restart");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		const adapterStep = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(adapterStep?.result).toBe("failed");
		expect(adapterStep?.detail).toContain("superseded");
		expect(receipt.steps.slice(2).every((step) => step.result === "skipped")).toBe(true);
		expect(drainCancelled).toBe(true);
		expect(drainClosed).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("receipt persistence failure after broker verification retains the old gateway fence", async () => {
	const { home, cleanup } = await tempHome();
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	for (const version of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, version, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${version}`);
	}
	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");
	const temporaryReceipt = `${restartReceiptPath(home)}.${process.pid}.tmp`;
	const commands: string[][] = [];
	let brokerLease: Lease | undefined;
	let gatewayLease: Lease | undefined;
	let brokerRunning = true;
	let brokerStarted = false;
	let gatewayRunning = true;
	let injectedAtBrokerProbe = false;
	let activeAssertActiveCalls = 0;
	let cancelled = false;
	let closed = false;
	let thrown: unknown;
	try {
		try {
			await runRestartStack({
				home,
				id: "post-broker-receipt-write-failure",
				trigger: "update",
				platform: "darwin",
				uid: 501,
				binDir: BIN_DIR,
				gjcVersionToPinAfterBrokerRestart: newVersion,
				env: { ...process.env, HOME: home },
				launchAgentsDir: join(home, "agents"),
				binaryModifiedAt: async () => DEPLOYED_AT,
				verifyTimeoutMs: 1_000,
				pollMs: 100,
				sleep: async () => {},
				runner: async (command) => {
					commands.push([...command]);
					if (command[1] === "bootout") {
						if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) {
							gatewayRunning = false;
							return 0;
						}
						brokerRunning = false;
						await brokerLease?.release();
						brokerLease = undefined;
						return 0;
					}
					if (command.includes("provision")) return 0;
					if (command[1] === "bootstrap") {
						brokerLease = await acquireLease(home, "broker");
						brokerRunning = true;
						brokerStarted = true;
						return 0;
					}
					return 0;
				},
				probe: async (label) => {
					if (label === "dev.gajaeway.broker") {
						if (!brokerRunning) return STOPPED;
						if (brokerStarted && !injectedAtBrokerProbe) {
							injectedAtBrokerProbe = true;
							await mkdir(temporaryReceipt);
						}
						return { pid: process.pid };
					}
					if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
					return { pid: process.pid };
				},
				isServiceInstalled: async () => true,
				prepareRestartDrain: async () => ({
					superseded: new AbortController().signal,
					assertActive: async () => {
						if (!brokerRunning)
							throw new Error("broker-dependent drain assertion must not run while the broker is stopped");
						activeAssertActiveCalls++;
					},
					cancel: async () => {
						cancelled = true;
					},
					close: async () => {
						closed = true;
					},
				}),
			});
		} catch (error) {
			thrown = error;
		}
		expect(injectedAtBrokerProbe).toBe(true);
		expect((thrown as NodeJS.ErrnoException | undefined)?.code).toBe("EISDIR");
		expect(activeAssertActiveCalls).toBe(1);
		expect(commands.map((command) => command[1])).toEqual(["bootout", "broker-agent", "bootstrap", "bootout"]);
		expect(commands.at(-1)).toEqual(["launchctl", "bootout", "gui/501/dev.gajaeway.gateway"]);
		expect(gatewayRunning).toBe(false);
		expect(await readlink(currentLink)).toBe(newVersion);
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		const persisted = await readRestartReceipt(home);
		expect(persisted?.state).toBe("running");
		expect(persisted?.drainPrepared).toBe(true);
		expect(persisted?.steps[0]?.brokerRecoveryState).toBeUndefined();
		gatewayLease = await acquireLease(home, "gateway");
		await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
			"full-stack broker recovery requires stopping the unverified gateway",
		);
		expect((await readRestartReceipt(home))?.state).toBe("running");
	} finally {
		await gatewayLease?.release();
		await brokerLease?.release();
		await cleanup();
	}
});

test.each([
	[1, "cancelled"],
	[3, "cancelled"],
	[1, "transferred"],
	[1, "unconfirmed"],
	[1, "failed"],
] as const)("verified gateway broker sync warning status %s cancellation=%s persists its drain outcome", async (provisionStatus, cancelOutcome) => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	await mkdir(source);
	await mkdir(dataSource);
	await writeFile(
		join(home, "broker", "provision", "manifest.json"),
		`${JSON.stringify({ version: 3, genId: "gen123", source, dataSource, entries: {} })}\n`,
		{ mode: 0o600 },
	);
	let reattachAttempts = 0;
	let replacementCancelled = false;
	let originalCancelled = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: `update-broker-sync-warning-${provisionStatus}`,
			trigger: "update",
			runner: async (command) => {
				if (command.includes("provision")) return provisionStatus;
				if (command[1] === "bootstrap")
					return host.options.runner(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
				return host.options.runner(command);
			},
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					reattachAttempts++;
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel:
							cancelOutcome === "unconfirmed"
								? async () => {
										replacementCancelled = true;
									}
								: async () => {
										replacementCancelled = true;
										if (cancelOutcome === "failed") throw new Error("cancellation was not confirmed");
										return cancelOutcome;
									},
						close: async () => {},
					};
				}
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {
						originalCancelled = true;
					},
					close: async () => {},
				};
			},
		});
		const finalized = cancelOutcome === "cancelled" || cancelOutcome === "transferred";
		expect(receipt.state).toBe(finalized ? "failed" : "indeterminate");
		expect(receipt.steps.every((step) => step.result === "ok")).toBe(true);
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.agentSync?.error).toBe(`broker-agent provision exited with status ${provisionStatus}`);
		expect(brokerStep?.brokerRecoveryState).toBe(finalized ? undefined : "recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toBe(
			finalized ? undefined : `broker-agent provision exited with status ${provisionStatus}`,
		);
		if (cancelOutcome === "failed") expect(receipt.detail).toContain("cancellation was not confirmed");
		else expect(receipt.detail).toContain(`broker-agent provision exited with status ${provisionStatus}`);
		if (finalized)
			expect(receipt.detail).toContain(
				cancelOutcome === "transferred"
					? "restart drain ownership transfer acknowledged"
					: "restart drain cancellation confirmed",
			);
		expect(reattachAttempts).toBe(1);
		expect(replacementCancelled).toBe(true);
		expect(originalCancelled).toBe(false);
		if (cancelOutcome === "failed") expect(receipt.drainReleasePending).toBe(true);
		else expect(receipt.drainReleasePending).toBeUndefined();
		expect(receipt.drainTransferred).toBe(cancelOutcome === "transferred" ? true : undefined);
		expect(await readRestartReceipt(home)).toEqual(receipt);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("verified gateway broker sync warning with a later adapter failure releases the drain before another launch", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, fail: "dev.gajaeway.adapter-discord" });
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	await mkdir(source);
	await mkdir(dataSource);
	await writeFile(
		join(home, "broker", "provision", "manifest.json"),
		`${JSON.stringify({ version: 3, genId: "gen123", source, dataSource, entries: {} })}\n`,
		{ mode: 0o600 },
	);
	let reattachAttempts = 0;
	let replacementCancelled = false;
	let originalCancelled = false;
	const prepareRestartDrain = async (
		_socketPath: string,
		_restartId: string,
		_trigger: "update" | "manual",
		prepareOptions?: { readonly mode?: "prepare" | "reattach" },
	) => {
		if (prepareOptions?.mode === "reattach") {
			reattachAttempts++;
			return {
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {
					replacementCancelled = true;
					return "cancelled" as const;
				},
				close: async () => {},
			};
		}
		return {
			superseded: new AbortController().signal,
			assertActive: async () => {},
			cancel: async () => {
				originalCancelled = true;
			},
			close: async () => {},
		};
	};
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "update-warning-adapter-failure",
			trigger: "update",
			runner: async (command) => {
				if (command.includes("provision")) return 1;
				if (command[1] === "bootstrap")
					return host.options.runner(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
				return host.options.runner(command);
			},
			prepareRestartDrain,
		});
		expect(receipt.state).toBe("failed");
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord")?.result).toBe("failed");
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord")?.detail).toContain(
			"exited with status 3",
		);
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.agentSync?.error).toBe("broker-agent provision exited with status 1");
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		expect(brokerStep?.brokerRecoveryReason).toBeUndefined();
		expect(receipt.detail).toContain("broker-agent provision exited with status 1");
		expect(receipt.detail).toContain("dev.gajaeway.adapter-discord failed");
		expect(receipt.detail).toContain("restart drain cancellation confirmed");
		expect(receipt.drainReleasePending).toBeUndefined();
		expect(await readRestartReceipt(home)).toEqual(receipt);
		expect(reattachAttempts).toBe(1);
		expect(replacementCancelled).toBe(true);
		expect(originalCancelled).toBe(false);
		expect(receipt.drainReleasePending).toBeUndefined();
		const launched = await launchRestartStack({
			home,
			platform: "darwin",
			worker: [process.execPath, "-e", "process.exit(0)"],
		});
		expect(launched.receipt.id).not.toBe(receipt.id);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("legacy gateway drain unknown verb with a provisioning warning reattaches and releases the inherited drain", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	await mkdir(source);
	await mkdir(dataSource);
	await writeFile(
		join(home, "broker", "provision", "manifest.json"),
		`${JSON.stringify({ version: 3, genId: "gen123", source, dataSource, entries: {} })}\n`,
		{ mode: 0o600 },
	);
	let reattachAttempts = 0;
	let replacementCancelled = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "legacy-unknown-verb-provision-warning",
			trigger: "update",
			runner: async (command) => {
				if (command[1] === "bootout") return 0;
				if (command.includes("provision")) return 1;
				if (command[1] === "bootstrap")
					return host.options.runner(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
				return host.options.runner(command);
			},
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					reattachAttempts++;
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							replacementCancelled = true;
							return "cancelled" as const;
						},
						close: async () => {},
					};
				}
				throw new ProtocolError("unknown_verb", "old gateway has no drain verb");
			},
		});
		expect(reattachAttempts).toBe(1);
		expect(replacementCancelled).toBe(true);
		expect(receipt.warning).toContain("running gateway lacks restart draining");
		expect(receipt.state).toBe("failed");
		expect(receipt.drainPrepared).toBe(false);
		expect(receipt.drainReleased).toBe(true);
		expect(receipt.drainReleasePending).toBeUndefined();
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.agentSync?.error).toBe("broker-agent provision exited with status 1");
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		expect(receipt.detail).toContain("broker-agent provision exited with status 1");
		expect(receipt.detail).toContain("restart drain cancellation confirmed");
		expect((await readRestartReceipt(home))?.drainReleased).toBe(true);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("legacy gateway update persists broker replacement intent before the broker stop and releases its inherited drain", async () => {
	const { home, cleanup } = await tempHome();
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	await mkdir(source);
	await mkdir(dataSource);
	await writeFile(
		join(home, "broker", "provision", "manifest.json"),
		`${JSON.stringify({ version: 3, genId: "gen123", source, dataSource, entries: {} })}\n`,
		{ mode: 0o600 },
	);
	const host = await fakeHost({ home });
	let persistedAtProvision: Awaited<ReturnType<typeof readRestartReceipt>>;
	let reattachAttempts = 0;
	let replacementCancelled = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "legacy-undrained-intent-before-stop",
			trigger: "update",
			runner: async (command) => {
				if (command.includes("provision")) {
					persistedAtProvision = await readRestartReceipt(home);
					return 0;
				}
				if (command[1] === "bootstrap")
					return host.options.runner(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
				return host.options.runner(command);
			},
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					reattachAttempts++;
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							replacementCancelled = true;
							return "cancelled" as const;
						},
						close: async () => {},
					};
				}
				throw new ProtocolError("unknown_verb", "old gateway has no drain verb");
			},
		});
		expect(persistedAtProvision?.state).toBe("running");
		expect(persistedAtProvision?.drainPrepared).toBe(false);
		expect(persistedAtProvision?.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBe(
			"recovery_required",
		);
		expect(reattachAttempts).toBe(1);
		expect(replacementCancelled).toBe(true);
		expect(receipt.state).toBe("ok");
		expect(receipt.warning).toContain("running gateway lacks restart draining");
		expect(receipt.drainReleased).toBe(true);
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
	} finally {
		await host.close();
		await cleanup();
	}
});

test("launcher retains a legacy running undrained update receipt with a pending broker step", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	try {
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: "legacy-running-undrained-update",
				trigger: "update",
				state: "running",
				drainPrepared: false,
				warning: "running gateway lacks restart draining; this update relies on durable turn recovery",
				platform: "darwin",
				requestedAt: "2026-12-17T00:00:00.000Z",
				steps: [
					{ label: "dev.gajaeway.broker", result: "pending" },
					{ label: "dev.gajaeway.gateway", result: "pending" },
				],
			}),
		);
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(runRestartStack({ ...host.options, id: "must-not-replace-undrained-broker" })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
	} finally {
		await host.close();
		await cleanup();
	}
});

test.each([
	{
		name: "indeterminate broker-stop timeout",
		state: "indeterminate",
		brokerResult: "failed",
		adapterResult: undefined,
		gatewayResult: "pending",
	},
	{
		name: "failed broker-ok dependent failure",
		state: "failed",
		brokerResult: "ok",
		adapterResult: "failed",
		gatewayResult: "skipped",
	},
	{
		name: "stale broker-ok dependent failure",
		state: "stale",
		brokerResult: "ok",
		adapterResult: "stale",
		gatewayResult: "skipped",
	},
] as const)("launcher, worker, and recovery preserve a base warned unprepared $name receipt until full-stack recovery", async (shape) => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const steps: RestartReceipt["steps"][number][] = [];
	if (shape.brokerResult === "failed") {
		steps.push({
			label: "dev.gajaeway.broker",
			result: "failed",
			command: ["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"],
			detail:
				"launchd operation could not be confirmed after command timeout: launchctl bootout gui/501/dev.gajaeway.broker",
		});
	} else {
		steps.push({ label: "dev.gajaeway.broker", result: "ok", exitStatus: 0 });
	}
	if (shape.adapterResult !== undefined) {
		steps.push({
			label: "dev.gajaeway.adapter-discord",
			result: shape.adapterResult,
			detail: shape.adapterResult === "stale" ? "no lease owner after restart" : "no running process after restart",
		});
	}
	steps.push({ label: "dev.gajaeway.gateway", result: shape.gatewayResult });
	const fixture: RestartReceipt = {
		id: `base-warned-unprepared-${shape.state}`,
		trigger: "update",
		state: shape.state,
		drainPrepared: false,
		warning: "running gateway lacks restart draining; this update relies on durable turn recovery",
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		...(shape.state === "indeterminate"
			? { detail: "launchd operation could not be confirmed after command timeout: launchctl bootout" }
			: {}),
		steps,
	};
	try {
		await writeFile(restartReceiptPath(home), `${JSON.stringify(fixture, null, 2)}\n`, { mode: 0o600 });
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(runRestartStack({ ...host.options, id: "must-not-replace-warned-unprepared" })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		expect(await readRestartReceipt(home)).toEqual(fixture);
		const gatewayLease = await acquireLease(home, "gateway");
		try {
			await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
				"full-stack broker recovery requires stopping the unverified gateway",
			);
			expect(await readRestartReceipt(home)).toEqual(fixture);
		} finally {
			await gatewayLease.release();
		}
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
		expect(recovered.drainPrepared).toBe(false);
		expect(recovered.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
		const launched = await launchRestartStack({
			home,
			platform: "darwin",
			worker: [process.execPath, "-e", "process.exit(0)"],
		});
		expect(launched.receipt.id).not.toBe(fixture.id);
	} finally {
		await host.close();
		await cleanup();
	}
});

test.each([
	1, 3,
] as const)("Darwin failed bootout with a positively stopped broker and provision status %s never reports ok", async (provisionStatus) => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	await mkdir(source);
	await mkdir(dataSource);
	await writeFile(
		join(home, "broker", "provision", "manifest.json"),
		`${JSON.stringify({ version: 3, genId: "gen123", source, dataSource, entries: {} })}\n`,
		{ mode: 0o600 },
	);
	const commands: string[][] = [];
	let brokerRunning = true;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: `darwin-failed-bootout-provision-${provisionStatus}`,
			trigger: "update",
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.broker")) {
						brokerRunning = false;
						return 3;
					}
					return 0;
				}
				if (command.includes("provision")) return provisionStatus;
				if (command[1] === "bootstrap") {
					brokerRunning = true;
					return host.options.runner(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
				}
				return host.options.runner(command);
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				return host.options.probe(label);
			},
		});
		expect(commands.some((command) => command.includes("provision"))).toBe(true);
		expect(commands.some((command) => command[1] === "bootstrap")).toBe(true);
		expect(commands.slice(3).map((command) => command.at(-1))).toEqual(
			restartOrder("darwin")
				.slice(1)
				.map((spec) => `gui/501/${spec.label}`),
		);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.steps.every((step) => step.result === "ok")).toBe(true);
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.agentSync?.error).toBe(`broker-agent provision exited with status ${provisionStatus}`);
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.detail).toContain(`broker-agent provision exited with status ${provisionStatus}`);
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.gateway")?.result).toBe("ok");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("Darwin failed bootout with a positively stopped broker continues to the gateway after a dependent failure", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	await mkdir(source);
	await mkdir(dataSource);
	await writeFile(
		join(home, "broker", "provision", "manifest.json"),
		`${JSON.stringify({ version: 3, genId: "gen123", source, dataSource, entries: {} })}\n`,
		{ mode: 0o600 },
	);
	const commands: string[][] = [];
	let brokerRunning = true;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "darwin-failed-bootout-dependent-failure",
			trigger: "update",
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.broker")) {
						brokerRunning = false;
						return 3;
					}
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[1] === "bootstrap") {
					brokerRunning = true;
					return host.options.runner(["launchctl", "kickstart", "-k", "gui/501/dev.gajaeway.broker"]);
				}
				if (command.at(-1)?.endsWith("/dev.gajaeway.adapter-discord")) return 3;
				return host.options.runner(command);
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				return host.options.probe(label);
			},
		});
		expect(commands.some((command) => command.at(-1)?.endsWith("/dev.gajaeway.gateway"))).toBe(true);
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		const adapterStep = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(brokerStep?.result).toBe("ok");
		expect(adapterStep?.result).toBe("failed");
		expect(gatewayStep?.result).toBe("ok");
		expect(receipt.state).toBe("indeterminate");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("recoverRestartStack accepts an acknowledged drain transfer when the gateway has no active drain", async () => {
	const { home, cleanup } = await tempHome();
	const socketPath = join(home, "gateway.sock");
	const gateway = await startBaseGatewayServer(socketPath, { cancelConfirmed: false });
	try {
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: "acknowledged-transfer-recovery",
				trigger: "update",
				state: "indeterminate",
				drainPrepared: true,
				drainTransferred: true,
				platform: "darwin",
				requestedAt: new Date().toISOString(),
				steps: [],
			}),
		);
		const recovered = await recoverRestartStack({
			home,
			gatewaySocketPath: socketPath,
			confirmServiceManagerSettled: true,
		});
		expect(recovered.state).toBe("failed");
		expect(recovered.drainPrepared).toBe(false);
		expect(recovered.drainReleasePending).toBeUndefined();
	} finally {
		gateway.stop();
		await cleanup();
	}
});

test("recoverRestartStack rejects an unconfirmed cancellation without an acknowledged transfer", async () => {
	const { home, cleanup } = await tempHome();
	const socketPath = join(home, "gateway.sock");
	const gateway = await startBaseGatewayServer(socketPath, { cancelConfirmed: false });
	try {
		await writeFile(
			restartReceiptPath(home),
			JSON.stringify({
				id: "unconfirmed-cancellation-recovery",
				trigger: "update",
				state: "indeterminate",
				drainPrepared: true,
				platform: "darwin",
				requestedAt: new Date().toISOString(),
				steps: [],
			}),
		);
		await expect(
			recoverRestartStack({
				home,
				gatewaySocketPath: socketPath,
				confirmServiceManagerSettled: true,
			}),
		).rejects.toThrow("gateway did not confirm restart-drain cancellation");
	} finally {
		gateway.stop();
		await cleanup();
	}
});

const legacyFailedBrokerReceipt = (overrides: {
	readonly id: string;
	readonly brokerRecoveryState: "recovery_required" | "not_attempted" | "recovered";
	readonly brokerDetail: string;
	readonly state?: "failed" | "stale";
	readonly result?: "failed" | "stale";
	readonly brokerRecoveryReason?: string;
}): RestartReceipt => ({
	id: overrides.id,
	trigger: "update",
	state: overrides.state ?? "failed",
	drainPrepared: true,
	platform: "darwin",
	requestedAt: "2026-12-17T00:00:00.000Z",
	steps: [
		{
			label: "dev.gajaeway.broker",
			result: overrides.result ?? "failed",
			detail: overrides.brokerDetail,
			...(overrides.brokerRecoveryState === "recovered"
				? {}
				: {
						exitStatus: 4,
						agentSync: {
							command: [
								join(BIN_DIR, "gajaeway-gateway"),
								"broker-agent",
								"provision",
								"--mode",
								"update",
								"--lease-wait-ms",
								"35000",
							],
							exitStatus: 4,
							error: "broker_agent_unrecoverable",
						},
					}),
			brokerRecoveryState: overrides.brokerRecoveryState,
			...(overrides.brokerRecoveryState === "recovered"
				? {}
				: {
						brokerRecoveryReason:
							overrides.brokerRecoveryReason ??
							(overrides.brokerRecoveryState === "not_attempted"
								? "failure was not a drain-rejection error"
								: overrides.brokerDetail),
					}),
		},
		{ label: "dev.gajaeway.gateway", result: "skipped" },
	],
});

test.each([
	"recovery_required",
	"recovered",
] as const)("launcher and worker preserve a legacy failed receipt with broker recovery state %s", async (brokerRecoveryState) => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const fixture = legacyFailedBrokerReceipt({
		id: "legacy-recovery-required",
		brokerRecoveryState,
		brokerDetail:
			brokerRecoveryState === "recovered"
				? "gateway restart drain was rejected; broker recovered and verified"
				: "broker restore failed; full-stack operator recovery is required",
	});
	try {
		await writeFile(restartReceiptPath(home), `${JSON.stringify(fixture, null, 2)}\n`, { mode: 0o600 });
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(runRestartStack({ ...host.options, id: "must-not-replace-legacy-recovery" })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		expect(await readRestartReceipt(home)).toEqual(fixture);
		const gatewayLease = await acquireLease(home, "gateway");
		try {
			await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
				"full-stack broker recovery requires stopping the unverified gateway",
			);
			expect(await readRestartReceipt(home)).toEqual(fixture);
		} finally {
			await gatewayLease.release();
		}
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
		expect(recovered.detail).toContain("operator recovered");
		expect(recovered.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
	} finally {
		await host.close();
		await cleanup();
	}
});

test("launcher retains the exact legacy stopped-broker failed receipt until full-stack recovery", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const fixture = legacyFailedBrokerReceipt({
		id: "legacy-stopped-broker",
		brokerRecoveryState: "not_attempted",
		brokerDetail: "broker left stopped: broker_agent_unrecoverable; run gajaeway setup --broker-agent",
	});
	try {
		await writeFile(restartReceiptPath(home), `${JSON.stringify(fixture, null, 2)}\n`, { mode: 0o600 });
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(runRestartStack({ ...host.options, id: "must-not-replace-stopped-broker" })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		expect(await readRestartReceipt(home)).toEqual(fixture);
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
		expect(recovered.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
	} finally {
		await host.close();
		await cleanup();
	}
});

test("launcher, worker, and recovery preserve a base failed-start broker receipt until full-stack recovery", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const fixture: RestartReceipt = {
		id: "base-failed-start-broker",
		trigger: "update",
		state: "failed",
		drainPrepared: true,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result: "failed",
				command: ["launchctl", "bootstrap", "gui/501", join(home, "agents", "dev.gajaeway.broker.plist")],
				exitStatus: 5,
				detail: `launchctl bootstrap gui/501 ${join(home, "agents", "dev.gajaeway.broker.plist")} exited with status 5; gjc pin restored to 0.5.5`,
				agentSync: {
					command: [
						join(BIN_DIR, "gajaeway-gateway"),
						"broker-agent",
						"provision",
						"--mode",
						"update",
						"--lease-wait-ms",
						"35000",
					],
					exitStatus: 0,
				},
				brokerRecoveryState: "not_attempted",
				brokerRecoveryReason: "failure was not a drain-rejection error",
			},
			{ label: "dev.gajaeway.gateway", result: "skipped" },
		],
	};
	try {
		await writeFile(restartReceiptPath(home), `${JSON.stringify(fixture, null, 2)}\n`, { mode: 0o600 });
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(runRestartStack({ ...host.options, id: "must-not-replace-failed-start-broker" })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		expect(await readRestartReceipt(home)).toEqual(fixture);
		const gatewayLease = await acquireLease(home, "gateway");
		try {
			await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
				"full-stack broker recovery requires stopping the unverified gateway",
			);
			expect(await readRestartReceipt(home)).toEqual(fixture);
		} finally {
			await gatewayLease.release();
		}
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
		expect(recovered.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
	} finally {
		await host.close();
		await cleanup();
	}
});

test.each([
	{
		name: "failed-start",
		state: "failed",
		result: "failed",
		exitStatus: 5,
		detail: "launchctl bootstrap gui/501 dev.gajaeway.broker exited with status 5",
	},
	{
		name: "unverified-start",
		state: "stale",
		result: "stale",
		exitStatus: 0,
		detail: "no lease owner after restart",
	},
] as const)("launcher, worker, and recovery preserve a base failed-stop uncleared broker $name receipt until full-stack recovery", async (shape) => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const fixture: RestartReceipt = {
		id: `base-not-stopped-${shape.name}`,
		trigger: "update",
		state: shape.state,
		drainPrepared: true,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{
				label: "dev.gajaeway.broker",
				result: shape.result,
				command: ["launchctl", "bootstrap", "gui/501", join(home, "agents", "dev.gajaeway.broker.plist")],
				exitStatus: shape.exitStatus,
				detail: shape.detail,
				agentSync: {
					command: [
						join(BIN_DIR, "gajaeway-gateway"),
						"broker-agent",
						"provision",
						"--mode",
						"update",
						"--lease-wait-ms",
						"35000",
					],
					exitStatus: 0,
				},
				brokerRecoveryState: "not_attempted",
				brokerRecoveryReason: "broker was not successfully stopped",
			},
			{ label: "dev.gajaeway.gateway", result: "skipped" },
		],
	};
	try {
		await writeFile(restartReceiptPath(home), `${JSON.stringify(fixture, null, 2)}\n`, { mode: 0o600 });
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(runRestartStack({ ...host.options, id: "must-not-replace-not-stopped-broker" })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		expect(await readRestartReceipt(home)).toEqual(fixture);
		const gatewayLease = await acquireLease(home, "gateway");
		try {
			await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
				"full-stack broker recovery requires stopping the unverified gateway",
			);
			expect(await readRestartReceipt(home)).toEqual(fixture);
		} finally {
			await gatewayLease.release();
		}
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
		expect(recovered.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
	} finally {
		await host.close();
		await cleanup();
	}
});

test.each([
	{ state: "failed", result: "failed" },
	{ state: "stale", result: "stale" },
] as const)("launcher and worker preserve a base started-unverified broker $state receipt until full-stack recovery", async ({
	state,
	result,
}) => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const fixture = legacyFailedBrokerReceipt({
		id: `legacy-started-unverified-${state}`,
		brokerRecoveryState: "not_attempted",
		brokerDetail: result === "stale" ? "MainPID did not change after restart" : "broker start verification failed",
		brokerRecoveryReason: "new broker was already started",
		state,
		result,
	});
	try {
		await writeFile(restartReceiptPath(home), `${JSON.stringify(fixture, null, 2)}\n`, { mode: 0o600 });
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(runRestartStack({ ...host.options, id: "must-not-replace-started-unverified" })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		expect(await readRestartReceipt(home)).toEqual(fixture);
		const gatewayLease = await acquireLease(home, "gateway");
		try {
			await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
				"full-stack broker recovery requires stopping the unverified gateway",
			);
			expect(await readRestartReceipt(home)).toEqual(fixture);
		} finally {
			await gatewayLease.release();
		}
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
		expect(recovered.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBeUndefined();
	} finally {
		await host.close();
		await cleanup();
	}
});

test("launcher, worker, and recovery preserve a base broker-ok gateway-skipped failed receipt until full-stack recovery", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home });
	const fixture: RestartReceipt = {
		id: "base-broker-ok-gateway-skipped",
		trigger: "update",
		state: "failed",
		drainPrepared: true,
		platform: "darwin",
		requestedAt: "2026-12-17T00:00:00.000Z",
		steps: [
			{ label: "dev.gajaeway.broker", result: "ok", exitStatus: 0 },
			{
				label: "dev.gajaeway.adapter-discord",
				result: "failed",
				detail: "launchctl kickstart exited with status 3",
			},
			{ label: "dev.gajaeway.gateway", result: "skipped" },
		],
	};
	try {
		await writeFile(restartReceiptPath(home), `${JSON.stringify(fixture, null, 2)}\n`, { mode: 0o600 });
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		await expect(runRestartStack({ ...host.options, id: "must-not-replace-base-broker-ok" })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		expect(await readRestartReceipt(home)).toEqual(fixture);
		const gatewayLease = await acquireLease(home, "gateway");
		try {
			await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
				"full-stack broker recovery requires stopping the unverified gateway",
			);
			expect(await readRestartReceipt(home)).toEqual(fixture);
		} finally {
			await gatewayLease.release();
		}
		const recovered = await recoverRestartStack({ home, confirmServiceManagerSettled: true });
		expect(recovered.state).toBe("failed");
		expect(recovered.detail).toContain("operator recovered");
		expect(recovered.drainPrepared).toBe(false);
		expect(await readRestartReceipt(home)).toEqual(recovered);
		const launched = await launchRestartStack({
			home,
			platform: "darwin",
			worker: [process.execPath, "-e", "process.exit(0)"],
		});
		expect(launched.receipt.id).not.toBe(fixture.id);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("legacy gateway transfer-only unknown_verb keeps a committed handoff fenced and recoverable", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	const drainController = new AbortController();
	let brokerLease: Lease | undefined;
	let brokerRunning = true;
	let fallbackCancelCalls = 0;
	let drainClosed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "legacy-transfer-committed",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(home, "broker");
					brokerRunning = true;
					return 0;
				}
				if (command.at(-1)?.includes("dev.gajaeway.adapter-discord"))
					drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" && !brokerRunning ? STOPPED : { pid: process.pid }),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.adapter-discord",
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 1_000,
			pollMs: 100,
			sleep: async () => {},
			prepareRestartDrain: async () => ({
				superseded: drainController.signal,
				assertActive: async () => {},
				cancel: async (cancelOptions) => {
					if (cancelOptions?.transferOnly)
						throw new ProtocolError("unknown_verb", "unknown verb: gateway.restart.transfer");
					fallbackCancelCalls++;
					return "cancelled";
				},
				close: async () => {
					drainClosed = true;
				},
			}),
		});
		expect(fallbackCancelCalls).toBe(0);
		expect(drainClosed).toBe(true);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("does not support transfer-only restart-drain handoff");
		expect(receipt.detail).toContain("committed broker replacement remains fenced");
		expect(receipt.steps[0]?.brokerRecoveryState).toBe("recovery_required");
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("legacy gateway transfer-only unknown_verb completes an uncommitted handoff through legacy cancel", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, installed: async (label) => label === "dev.gajaeway.adapter-discord" });
	const superseded = new AbortController();
	let fallbackCancelCalls = 0;
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "legacy-transfer-uncommitted",
			runner: async (command) => {
				const status = await host.options.runner(command);
				superseded.abort(new Error("owner restart requested"));
				return status;
			},
			prepareRestartDrain: async () => ({
				superseded: superseded.signal,
				assertActive: async () => {},
				cancel: async (cancelOptions) => {
					if (cancelOptions?.transferOnly)
						throw new ProtocolError("unknown_verb", "unknown verb: gateway.restart.transfer");
					fallbackCancelCalls++;
					return "transferred";
				},
				close: async () => {},
			}),
		});
		expect(fallbackCancelCalls).toBe(1);
		expect(receipt.state).toBe("failed");
		expect(receipt.detail).toContain("handed off to an owner restart");
		expect(receipt.steps.some((step) => step.brokerRecoveryState !== undefined)).toBe(false);
	} finally {
		await host.close();
		await cleanup();
	}
});

async function installFakeSystemdJobProbe(
	binDir: string,
	mode: "empty" | "canceled" | "delayed-empty",
): Promise<{ readonly argsPath: string }> {
	const argsPath = join(binDir, "systemctl-args");
	const canceledPath = join(binDir, "systemd-jobs-canceled");
	const script =
		mode === "empty"
			? `#!/bin/sh\nprintf '%s\\n' "$*" >> "${argsPath}"\nexit 0\n`
			: mode === "delayed-empty"
				? `#!/bin/sh\nprintf '%s\\n' "$*" >> "${argsPath}"\ncase " $* " in\n  *" list-jobs "*) sleep 0.2 ;;\nesac\nexit 0\n`
				: `#!/bin/sh\nprintf '%s\\n' "$*" >> "${argsPath}"\ncase " $* " in\n  *" cancel "*) : > "${canceledPath}" ;;\nesac\ncase " $* " in\n  *" list-jobs "*)\n    if [ -f "${canceledPath}" ]; then exit 0; fi\n    printf ' 42 gajaeway-gateway.service stop running\\n'\n    ;;\nesac\nexit 0\n`;
	const command = join(binDir, "systemctl");
	await writeFile(command, script);
	await chmod(command, 0o755);
	return { argsPath };
}

test.each([
	"empty",
	"canceled",
] as const)("Linux timed-out fail-closed gateway stop with %s systemd jobs falls back to the replacement broker", async (jobsMode) => {
	const { home, cleanup } = await tempHome();
	const fakeBinDir = join(home, "fake-systemctl");
	const unitDir = join(home, "units");
	const previousPath = process.env.PATH;
	const commands: string[][] = [];
	let clock = Date.now();
	let brokerLease: Lease | undefined;
	let brokerRunning = false;
	let gatewayStopTimeouts = 0;
	try {
		await mkdir(fakeBinDir);
		await mkdir(unitDir);
		const { argsPath } = await installFakeSystemdJobProbe(fakeBinDir, jobsMode);
		process.env.PATH = `${fakeBinDir}:${previousPath ?? ""}`;
		const receipt = await runRestartStack({
			home,
			id: `linux-fail-closed-gateway-stop-timeout-${jobsMode}`,
			trigger: "update",
			platform: "linux",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			unitDir,
			now: () => clock,
			sleep: async (ms) => {
				clock += ms;
			},
			verifyTimeoutMs: 25,
			pollMs: 10,
			commandTimeoutMs: 20,
			binaryModifiedAt: async () => DEPLOYED_AT,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.gateway",
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {},
				close: async () => {},
			}),
			runner: async (command, runOptions) => {
				commands.push([...command]);
				if (command.includes("provision")) return 0;
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-broker.service")) {
					brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command[0] === "systemctl" && command.includes("start") && command.includes("gajaeway-broker.service")) {
					brokerLease = await acquireLease(home, "broker");
					brokerRunning = true;
					return 0;
				}
				if (command[0] === "systemctl" && command.includes("restart") && command.includes("gajaeway-gateway.service"))
					return 0;
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-gateway.service")) {
					gatewayStopTimeouts++;
					const signal = runOptions?.signal;
					if (signal === undefined) throw new Error("missing gateway stop timeout signal");
					return new Promise<number>((_, reject) => {
						if (signal.aborted) reject(signal.reason ?? new Error("aborted"));
						signal.addEventListener("abort", () => reject(signal.reason ?? new Error("aborted")), { once: true });
					});
				}
				throw new Error(`unexpected command: ${command.join(" ")}`);
			},
		});
		expect(commands).toEqual([
			["systemctl", "--user", "stop", "gajaeway-broker.service"],
			[join(BIN_DIR, "gajaeway-gateway"), "broker-agent", "provision", "--mode", "update", "--lease-wait-ms", "35000"],
			["systemctl", "--user", "start", "gajaeway-broker.service"],
			["systemctl", "--user", "restart", "gajaeway-gateway.service"],
			["systemctl", "--user", "stop", "gajaeway-gateway.service"],
			["systemctl", "--user", "stop", "gajaeway-broker.service"],
		]);
		expect(gatewayStopTimeouts).toBe(1);
		expect(brokerRunning).toBe(false);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("fail-closed gateway stop did not verify");
		expect(receipt.detail).toContain("stop command timed out after systemd jobs settled without an accepted exit");
		expect(receipt.detail).toContain("no proof that an automatic restart is suppressed");
		expect(receipt.detail).toContain("replacement broker stopped");
		expect(receipt.detail).not.toContain("unverified gateway stopped");
		expect(receipt.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState).toBe(
			"recovery_required",
		);
		expect(await leaseHeld(home, "gateway")).toBe(false);
		const systemctlArgs = await Bun.file(argsPath).text();
		expect(systemctlArgs).toContain("--user list-jobs --no-legend --no-pager");
		if (jobsMode === "canceled") expect(systemctlArgs).toContain("--user cancel 42");
	} finally {
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		await brokerLease?.release();
		await cleanup();
	}
});

test.each([
	"empty",
	"canceled",
] as const)("Linux timed-out initial update broker stop with %s systemd jobs persists recovery, preserves the new pin, and fail-closed stops the gateway", async (jobsMode) => {
	const { home, cleanup } = await tempHome();
	const fakeBinDir = join(home, "fake-systemctl");
	const unitDir = join(home, "units");
	const layout = homeLayout(home);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";
	const previousPath = process.env.PATH;
	const commands: string[][] = [];
	let cancelCalls = 0;
	let closed = false;
	let gatewayStopCalls = 0;
	const gatewayStopPins: string[] = [];
	let brokerStopTimedOut = false;
	let persistedAtGatewayStop: RestartReceipt | undefined;
	try {
		await mkdir(fakeBinDir);
		await mkdir(unitDir);
		for (const version of [oldVersion, newVersion])
			await mkdir(join(layout.gjcPrefix, version, "bin"), { recursive: true });
		await symlink(oldVersion, layout.gjcCurrent, "dir");
		const { argsPath } = await installFakeSystemdJobProbe(fakeBinDir, jobsMode);
		process.env.PATH = `${fakeBinDir}:${previousPath ?? ""}`;
		expect(await leaseHeld(home, "broker")).toBe(false);
		expect(await leaseHeld(home, "gateway")).toBe(false);
		const receipt = await runRestartStack({
			home,
			id: `linux-update-initial-broker-stop-timeout-${jobsMode}`,
			trigger: "update",
			platform: "linux",
			uid: 501,
			binDir: BIN_DIR,
			gjcVersionToPinAfterBrokerRestart: newVersion,
			env: { ...process.env, HOME: home },
			unitDir,
			commandTimeoutMs: 20,
			verifyTimeoutMs: 25,
			pollMs: 10,
			binaryModifiedAt: async () => DEPLOYED_AT,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async () => STOPPED,
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					if (brokerStopTimedOut) throw new Error("assertActive called after broker stop timed out");
				},
				cancel: async () => {
					cancelCalls++;
					return "cancelled";
				},
				close: async () => {
					closed = true;
				},
			}),
			runner: async (command, runOptions) => {
				commands.push([...command]);
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-broker.service")) {
					const signal = runOptions?.signal;
					if (signal === undefined) throw new Error("missing broker stop timeout signal");
					return new Promise<number>((_, reject) => {
						const onAbort = () => {
							brokerStopTimedOut = true;
							reject(signal.reason ?? new Error("aborted"));
						};
						if (signal.aborted) onAbort();
						else signal.addEventListener("abort", onAbort, { once: true });
					});
				}
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-gateway.service")) {
					gatewayStopCalls++;
					persistedAtGatewayStop = await readRestartReceipt(home);
					gatewayStopPins.push(await readlink(layout.gjcCurrent));
					return 0;
				}
				throw new Error(`unexpected command: ${command.join(" ")}`);
			},
		});
		expect(commands).toEqual([
			["systemctl", "--user", "stop", "gajaeway-broker.service"],
			["systemctl", "--user", "stop", "gajaeway-gateway.service"],
		]);
		expect(gatewayStopCalls).toBe(1);
		expect(gatewayStopPins).toEqual([newVersion]);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("initial broker stop timed out");
		expect(receipt.detail).toContain("old gateway drain retained");
		expect(receipt.detail).toContain("broker may have stopped");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).toContain("unverified gateway stopped");
		expect(receipt.detail).not.toContain("fail-closed gateway stop did not verify");
		expect(receipt.detail).not.toContain("replacement broker stopped");
		expect(receipt.detail).not.toContain("gjc pin restored");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("timed out after systemd jobs settled without an accepted stop");
		expect(brokerStep?.detail).not.toContain("gjc pin restored");
		expect(brokerStep?.exitStatus).toBeUndefined();
		expect(brokerStep?.agentSync).toBeUndefined();
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toContain("broker stop timed out");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(receipt.steps.every((step) => step.result !== "ok")).toBe(true);
		expect(cancelCalls).toBe(0);
		expect(closed).toBe(true);
		expect(await readlink(layout.gjcCurrent)).toBe(newVersion);
		expect(persistedAtGatewayStop?.state).toBe("indeterminate");
		expect(persistedAtGatewayStop?.detail).toContain("broker may have stopped");
		const boundaryBroker = persistedAtGatewayStop?.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(boundaryBroker?.result).toBe("failed");
		expect(boundaryBroker?.exitStatus).toBeUndefined();
		expect(boundaryBroker?.agentSync).toBeUndefined();
		expect(boundaryBroker?.brokerRecoveryState).toBe("recovery_required");
		expect(boundaryBroker?.brokerRecoveryReason).toContain("broker stop timed out");
		const persisted = await readRestartReceipt(home);
		expect(persisted).toEqual(receipt);
		const persistedBroker = persisted?.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(persistedBroker?.brokerRecoveryState).toBe("recovery_required");
		expect(persistedBroker?.brokerRecoveryReason).toContain("broker stop timed out");
		expect(persistedBroker?.exitStatus).toBeUndefined();
		expect(await leaseHeld(home, "gateway")).toBe(false);
		const systemctlArgs = await Bun.file(argsPath).text();
		expect(systemctlArgs).toContain("--user list-jobs --no-legend --no-pager");
		if (jobsMode === "canceled") expect(systemctlArgs).toContain("--user cancel 42");
	} finally {
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		await cleanup();
	}
});

test.each([
	"timeout",
	"settlement",
] as const)("Linux timed-out initial update broker stop superseded during %s preserves the new pin and recovery fence with transfer-only handoff", async (timing) => {
	const { home, cleanup } = await tempHome();
	const fakeBinDir = join(home, "fake-systemctl");
	const unitDir = join(home, "units");
	const layout = homeLayout(home);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";
	const previousPath = process.env.PATH;
	const drainController = new AbortController();
	const commands: string[][] = [];
	let supersedeTimer: ReturnType<typeof setTimeout> | undefined;
	let transferOnlyCalls = 0;
	let uncommittedCancelCalls = 0;
	let handoffBoundaryChecked = false;
	let settlementMarkersChecked = false;
	let settlementMarkerError: unknown;
	let closed = false;
	try {
		await mkdir(fakeBinDir);
		await mkdir(unitDir);
		for (const version of [oldVersion, newVersion])
			await mkdir(join(layout.gjcPrefix, version, "bin"), { recursive: true });
		await symlink(oldVersion, layout.gjcCurrent, "dir");
		const { argsPath } = await installFakeSystemdJobProbe(
			fakeBinDir,
			timing === "settlement" ? "delayed-empty" : "empty",
		);
		process.env.PATH = `${fakeBinDir}:${previousPath ?? ""}`;
		const receipt = await runRestartStack({
			home,
			id: `linux-update-initial-broker-stop-superseded-${timing}`,
			trigger: "update",
			platform: "linux",
			uid: 501,
			binDir: BIN_DIR,
			gjcVersionToPinAfterBrokerRestart: newVersion,
			env: { ...process.env, HOME: home },
			unitDir,
			commandTimeoutMs: 20,
			verifyTimeoutMs: 1_000,
			pollMs: 10,
			binaryModifiedAt: async () => DEPLOYED_AT,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async () => STOPPED,
			prepareRestartDrain: async () => ({
				superseded: drainController.signal,
				assertActive: async () => {},
				cancel: async (cancelOptions) => {
					if (cancelOptions?.transferOnly) {
						expect(cancelOptions).toEqual({ transferOnly: true });
						transferOnlyCalls++;
						const persisted = await readRestartReceipt(home);
						expect(persisted?.state).toBe("indeterminate");
						expect(persisted?.detail).toContain("broker may have stopped");
						const persistedBroker = persisted?.steps.find((step) => step.label === "dev.gajaeway.broker");
						expect(persistedBroker?.result).toBe("failed");
						expect(persistedBroker?.exitStatus).toBeUndefined();
						expect(persistedBroker?.agentSync).toBeUndefined();
						expect(persistedBroker?.brokerRecoveryState).toBe("recovery_required");
						expect(persistedBroker?.brokerRecoveryReason).toContain("broker stop timed out");
						expect(await readlink(layout.gjcCurrent)).toBe(newVersion);
						handoffBoundaryChecked = true;
						return "transferred";
					}
					uncommittedCancelCalls++;
					return "cancelled";
				},
				close: async () => {
					closed = true;
				},
			}),
			runner: async (command, runOptions) => {
				commands.push([...command]);
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-broker.service")) {
					const signal = runOptions?.signal;
					if (signal === undefined) throw new Error("missing broker stop timeout signal");
					return new Promise<number>((_, reject) => {
						const supersede = () =>
							drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
						const onAbort = () => {
							if (timing === "timeout") supersede();
							else {
								supersedeTimer = setTimeout(() => {
									void (async () => {
										try {
											for (let attempt = 0; attempt < 20; attempt++) {
												const persisted = await readRestartReceipt(home);
												const persistedBroker = persisted?.steps.find((step) => step.label === "dev.gajaeway.broker");
												if (
													persisted?.state === "indeterminate" &&
													persistedBroker?.brokerRecoveryState === "recovery_required"
												) {
													expect(persisted.detail).toContain("broker may have stopped");
													expect(persistedBroker.exitStatus).toBeUndefined();
													expect(persistedBroker.brokerRecoveryReason).toContain("broker stop timed out");
													settlementMarkersChecked = true;
													break;
												}
												await Bun.sleep(5);
											}
											expect(settlementMarkersChecked).toBe(true);
										} catch (error) {
											settlementMarkerError = error;
										} finally {
											drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
										}
									})();
								}, 10);
							}
							reject(signal.reason ?? new Error("broker stop timed out"));
						};
						if (signal.aborted) onAbort();
						else signal.addEventListener("abort", onAbort, { once: true });
					});
				}
				throw new Error(`unexpected command: ${command.join(" ")}`);
			},
		});
		expect(settlementMarkerError).toBeUndefined();
		if (timing === "settlement") expect(settlementMarkersChecked).toBe(true);
		expect(commands).toEqual([["systemctl", "--user", "stop", "gajaeway-broker.service"]]);
		expect(commands.some((command) => command.includes("gajaeway-gateway.service"))).toBe(false);
		expect(commands.some((command) => command.includes("provision") || command.includes("start"))).toBe(false);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("handed off to an owner restart");
		expect(receipt.detail).toContain("committed broker replacement remains fenced");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).not.toContain("unverified gateway stopped");
		expect(receipt.detail).not.toContain("fail-closed gateway stop");
		expect(receipt.detail).not.toContain("gjc pin restored");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("superseded");
		expect(brokerStep?.exitStatus).toBeUndefined();
		expect(brokerStep?.agentSync).toBeUndefined();
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toContain("broker stop timed out");
		expect(brokerStep?.detail).not.toContain("gjc pin restored");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(receipt.steps.every((step) => step.result !== "ok")).toBe(true);
		expect(transferOnlyCalls).toBe(1);
		expect(handoffBoundaryChecked).toBe(true);
		expect(uncommittedCancelCalls).toBe(0);
		expect(closed).toBe(true);
		expect(await readlink(layout.gjcCurrent)).toBe(newVersion);
		const persisted = await readRestartReceipt(home);
		expect(persisted).toEqual(receipt);
		const persistedBroker = persisted?.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(persistedBroker?.brokerRecoveryState).toBe("recovery_required");
		expect(persistedBroker?.exitStatus).toBeUndefined();
		expect(persistedBroker?.brokerRecoveryReason).toContain("broker stop timed out");
		expect(await leaseHeld(home, "gateway")).toBe(false);
		const systemctlArgs = await Bun.file(argsPath).text();
		expect(systemctlArgs).toContain("--user list-jobs --no-legend --no-pager");
	} finally {
		if (supersedeTimer !== undefined) clearTimeout(supersedeTimer);
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		await cleanup();
	}
});

test("Linux timed-out stale service disable fails closed and preserves the unit", async () => {
	const { home, cleanup } = await tempHome();
	const fakeBinDir = join(home, "fake-systemctl");
	const binDir = join(home, "bin");
	const unitDir = join(home, "units");
	const admin = serviceSpecs().find((spec) => spec.id === "admin");
	if (!admin) throw new Error("admin service spec not found");
	const stalePath = systemdUnitPath(admin, unitDir);
	const previousPath = process.env.PATH;
	const commands: string[][] = [];
	try {
		await mkdir(fakeBinDir);
		await mkdir(binDir);
		await mkdir(unitDir);
		await writeFile(stalePath, "stale systemd unit");
		await installFakeSystemdJobProbe(fakeBinDir, "empty");
		process.env.PATH = `${fakeBinDir}:${previousPath ?? ""}`;
		const receipt = await runRestartStack({
			home,
			id: "linux-stale-disable-timeout",
			platform: "linux",
			binDir,
			unitDir,
			env: { ...process.env, HOME: home },
			commandTimeoutMs: 20,
			probe: async () => STOPPED,
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {},
				close: async () => {},
			}),
			runner: async (command, runOptions) => {
				commands.push([...command]);
				if (
					command[0] === "systemctl" &&
					command.includes("disable") &&
					command.includes("--now") &&
					command.includes("gajaeway-admin.service")
				) {
					const signal = runOptions?.signal;
					if (signal === undefined) throw new Error("missing stale disable timeout signal");
					return new Promise<number>((_, reject) => {
						if (signal.aborted) reject(signal.reason ?? new Error("aborted"));
						signal.addEventListener("abort", () => reject(signal.reason ?? new Error("aborted")), { once: true });
					});
				}
				throw new Error(`unexpected command: ${command.join(" ")}`);
			},
		});
		expect(commands).toEqual([["systemctl", "--user", "disable", "--now", "gajaeway-admin.service"]]);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("stale service cleanup failed");
		expect(receipt.detail).toContain("stale service command timed out without an accepted exit");
		expect(await Bun.file(stalePath).exists()).toBe(true);
	} finally {
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		await cleanup();
	}
});

test.each([
	"MainPID=0",
	"throws",
] as const)("Linux timed-out update broker start after an accepted stop preserves the new pin and recovery fence when verification fails with %s", async (probeMode) => {
	const { home, cleanup } = await tempHome();
	const fakeBinDir = join(home, "fake-systemctl");
	const unitDir = join(home, "units");
	const layout = homeLayout(home);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";
	const previousPath = process.env.PATH;
	const commands: string[][] = [];
	let clock = Date.now();
	let gatewayRunning = true;
	let cancelled = false;
	let closed = false;
	try {
		await mkdir(fakeBinDir);
		await mkdir(unitDir);
		for (const version of [oldVersion, newVersion])
			await mkdir(join(layout.gjcPrefix, version, "bin"), { recursive: true });
		await symlink(oldVersion, layout.gjcCurrent, "dir");
		const { argsPath } = await installFakeSystemdJobProbe(fakeBinDir, "empty");
		process.env.PATH = `${fakeBinDir}:${previousPath ?? ""}`;
		const receipt = await runRestartStack({
			home,
			id: `linux-update-broker-start-timeout-verify-${probeMode}`,
			trigger: "update",
			platform: "linux",
			uid: 501,
			binDir: BIN_DIR,
			gjcVersionToPinAfterBrokerRestart: newVersion,
			env: { ...process.env, HOME: home },
			unitDir,
			now: () => clock,
			sleep: async (ms) => {
				clock += ms;
			},
			commandTimeoutMs: 20,
			verifyTimeoutMs: 25,
			pollMs: 10,
			binaryModifiedAt: async () => DEPLOYED_AT,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.gateway",
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") {
					if (probeMode === "throws") throw new Error("broker MainPID verification failed");
					return STOPPED;
				}
				return label === "dev.gajaeway.gateway" && gatewayRunning ? { pid: process.pid } : STOPPED;
			},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
			runner: async (command, runOptions) => {
				commands.push([...command]);
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-broker.service"))
					return 0;
				if (command.includes("provision")) return 0;
				if (command[0] === "systemctl" && command.includes("start") && command.includes("gajaeway-broker.service")) {
					const signal = runOptions?.signal;
					if (signal === undefined) throw new Error("missing broker start timeout signal");
					return new Promise<number>((_, reject) => {
						if (signal.aborted) reject(signal.reason ?? new Error("aborted"));
						signal.addEventListener("abort", () => reject(signal.reason ?? new Error("aborted")), {
							once: true,
						});
					});
				}
				if (command[0] === "systemctl" && command.includes("stop") && command.includes("gajaeway-gateway.service")) {
					gatewayRunning = false;
					return 0;
				}
				throw new Error(`unexpected command: ${command.join(" ")}`);
			},
		});
		expect(commands).toEqual([
			["systemctl", "--user", "stop", "gajaeway-broker.service"],
			[join(BIN_DIR, "gajaeway-gateway"), "broker-agent", "provision", "--mode", "update", "--lease-wait-ms", "35000"],
			["systemctl", "--user", "start", "gajaeway-broker.service"],
			["systemctl", "--user", "stop", "gajaeway-gateway.service"],
		]);
		expect(gatewayRunning).toBe(false);
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.exitStatus).toBeUndefined();
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.detail).not.toContain("gjc pin restored");
		if (probeMode === "MainPID=0") {
			expect(brokerStep?.detail).toContain("no running process after restart");
			expect(brokerStep?.detail).toContain("timed out after systemd jobs settled without an accepted exit");
		} else {
			expect(brokerStep?.detail).toContain("broker MainPID verification failed");
		}
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(receipt.steps.every((step) => step.result !== "ok")).toBe(true);
		expect(await readlink(layout.gjcCurrent)).toBe(newVersion);
		const persisted = await readRestartReceipt(home);
		expect(persisted?.state).toBe("indeterminate");
		const persistedBroker = persisted?.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(persistedBroker?.brokerRecoveryState).toBe("recovery_required");
		expect(persistedBroker?.exitStatus).toBeUndefined();
		const systemctlArgs = await Bun.file(argsPath).text();
		expect(systemctlArgs).toContain("--user list-jobs --no-legend --no-pager");
		await expect(
			runRestartStack({
				home,
				id: `linux-update-broker-start-timeout-reentry-${probeMode}`,
				platform: "linux",
				binDir: BIN_DIR,
				env: { ...process.env, HOME: home },
				isServiceInstalled: async () => false,
				probe: async () => STOPPED,
				prepareRestartDrain: async () => ({
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {},
					close: async () => {},
				}),
				runner: async (command) => {
					throw new Error(`unexpected command: ${command.join(" ")}`);
				},
			}),
		).rejects.toThrow("full-stack broker recovery is required before another restart");
	} finally {
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		await cleanup();
	}
});

test("Linux timed-out manual broker restart with settled empty jobs keeps the new pin, recovery fence, and uncancelled drain", async () => {
	const { home, cleanup } = await tempHome();
	const fakeBinDir = join(home, "fake-systemctl");
	const unitDir = join(home, "units");
	const layout = homeLayout(home);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";
	const previousPath = process.env.PATH;
	const commands: string[][] = [];
	let clock = Date.now();
	let cancelled = false;
	let closed = false;
	try {
		await mkdir(fakeBinDir);
		await mkdir(unitDir);
		for (const version of [oldVersion, newVersion])
			await mkdir(join(layout.gjcPrefix, version, "bin"), { recursive: true });
		await symlink(oldVersion, layout.gjcCurrent, "dir");
		const { argsPath } = await installFakeSystemdJobProbe(fakeBinDir, "empty");
		process.env.PATH = `${fakeBinDir}:${previousPath ?? ""}`;
		expect(await leaseHeld(home, "broker")).toBe(false);
		const receipt = await runRestartStack({
			home,
			id: "linux-manual-broker-restart-timeout",
			trigger: "manual",
			platform: "linux",
			uid: 501,
			binDir: BIN_DIR,
			gjcVersionToPinAfterBrokerRestart: newVersion,
			env: { ...process.env, HOME: home },
			unitDir,
			now: () => clock,
			sleep: async (ms) => {
				clock += ms;
			},
			commandTimeoutMs: 20,
			verifyTimeoutMs: 25,
			pollMs: 10,
			binaryModifiedAt: async () => DEPLOYED_AT,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async () => STOPPED,
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
			runner: async (command, runOptions) => {
				commands.push([...command]);
				if (command[0] === "systemctl" && command.includes("restart") && command.includes("gajaeway-broker.service")) {
					const signal = runOptions?.signal;
					if (signal === undefined) throw new Error("missing broker restart timeout signal");
					return new Promise<number>((_, reject) => {
						if (signal.aborted) reject(signal.reason ?? new Error("aborted"));
						signal.addEventListener("abort", () => reject(signal.reason ?? new Error("aborted")), {
							once: true,
						});
					});
				}
				throw new Error(`unexpected command: ${command.join(" ")}`);
			},
		});
		expect(commands).toEqual([["systemctl", "--user", "restart", "gajaeway-broker.service"]]);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("old gateway drain retained");
		expect(receipt.detail).toContain("full-stack operator recovery");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.exitStatus).toBeUndefined();
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.detail).toContain("no running process after restart");
		expect(brokerStep?.detail).toContain("timed out after systemd jobs settled without an accepted exit");
		expect(brokerStep?.detail).not.toContain("gjc pin restored");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(receipt.steps.every((step) => step.result !== "ok")).toBe(true);
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		expect(await leaseHeld(home, "broker")).toBe(false);
		expect(await readlink(layout.gjcCurrent)).toBe(newVersion);
		const persisted = await readRestartReceipt(home);
		expect(persisted?.state).toBe("indeterminate");
		const persistedBroker = persisted?.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(persistedBroker?.brokerRecoveryState).toBe("recovery_required");
		expect(persistedBroker?.exitStatus).toBeUndefined();
		const systemctlArgs = await Bun.file(argsPath).text();
		expect(systemctlArgs).toContain("--user list-jobs --no-legend --no-pager");
	} finally {
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		await cleanup();
	}
});

test.each([
	"timeout",
	"settlement",
] as const)("Linux timed-out manual broker restart superseded during %s preserves the pin and committed recovery fence with transfer-only handoff", async (timing) => {
	const { home, cleanup } = await tempHome();
	const fakeBinDir = join(home, "fake-systemctl");
	const unitDir = join(home, "units");
	const layout = homeLayout(home);
	const oldVersion = "0.19.0";
	const newVersion = "0.21.0";
	const previousPath = process.env.PATH;
	const drainController = new AbortController();
	const commands: string[][] = [];
	let supersedeTimer: ReturnType<typeof setTimeout> | undefined;
	let transferOnlyCalls = 0;
	let uncommittedCancelCalls = 0;
	let closed = false;
	try {
		await mkdir(fakeBinDir);
		await mkdir(unitDir);
		for (const version of [oldVersion, newVersion])
			await mkdir(join(layout.gjcPrefix, version, "bin"), { recursive: true });
		await symlink(oldVersion, layout.gjcCurrent, "dir");
		await installFakeSystemdJobProbe(fakeBinDir, timing === "settlement" ? "delayed-empty" : "empty");
		process.env.PATH = `${fakeBinDir}:${previousPath ?? ""}`;
		const receipt = await runRestartStack({
			home,
			id: `linux-manual-broker-timeout-superseded-${timing}`,
			trigger: "manual",
			platform: "linux",
			uid: 501,
			binDir: BIN_DIR,
			gjcVersionToPinAfterBrokerRestart: newVersion,
			env: { ...process.env, HOME: home },
			unitDir,
			commandTimeoutMs: 20,
			verifyTimeoutMs: 1_000,
			pollMs: 10,
			binaryModifiedAt: async () => DEPLOYED_AT,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async () => STOPPED,
			prepareRestartDrain: async () => ({
				superseded: drainController.signal,
				assertActive: async () => {},
				cancel: async (cancelOptions) => {
					if (cancelOptions?.transferOnly) {
						transferOnlyCalls++;
						return "transferred";
					}
					uncommittedCancelCalls++;
					return "cancelled";
				},
				close: async () => {
					closed = true;
				},
			}),
			runner: async (command, runOptions) => {
				commands.push([...command]);
				if (command[0] === "systemctl" && command.includes("restart") && command.includes("gajaeway-broker.service")) {
					const signal = runOptions?.signal;
					if (signal === undefined) throw new Error("missing broker restart timeout signal");
					return new Promise<number>((_, reject) => {
						const supersede = () =>
							drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
						const onAbort = () => {
							if (timing === "timeout") supersede();
							else supersedeTimer = setTimeout(supersede, 10);
							reject(signal.reason ?? new Error("broker restart timed out"));
						};
						if (signal.aborted) onAbort();
						else signal.addEventListener("abort", onAbort, { once: true });
					});
				}
				throw new Error(`unexpected command: ${command.join(" ")}`);
			},
		});
		expect(commands).toEqual([["systemctl", "--user", "restart", "gajaeway-broker.service"]]);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("handed off to an owner restart");
		expect(receipt.detail).toContain("committed broker replacement remains fenced");
		expect(receipt.detail).toContain("full-stack operator recovery");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("superseded");
		expect(brokerStep?.exitStatus).toBeUndefined();
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.detail).not.toContain("gjc pin restored");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(receipt.steps.every((step) => step.result !== "ok")).toBe(true);
		expect(transferOnlyCalls).toBe(1);
		expect(uncommittedCancelCalls).toBe(0);
		expect(closed).toBe(true);
		expect(await readlink(layout.gjcCurrent)).toBe(newVersion);
		const persisted = await readRestartReceipt(home);
		expect(persisted?.state).toBe("indeterminate");
		const persistedBroker = persisted?.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(persistedBroker?.brokerRecoveryState).toBe("recovery_required");
		expect(persistedBroker?.exitStatus).toBeUndefined();
	} finally {
		if (supersedeTimer !== undefined) clearTimeout(supersedeTimer);
		if (previousPath === undefined) delete process.env.PATH;
		else process.env.PATH = previousPath;
		await cleanup();
	}
});

test("supervisorArgv escapes the gateway cgroup on systemd without bootout", () => {
	const worker = ["/opt/bin/gajaeway", "ops", "restart-stack", "--run", "r1"];
	expect(supervisorArgv("darwin", worker, "/h", "r1")).toEqual(worker);
	const socketPath = "/run/user/1000/gajaeway/custom.sock";
	const linux = supervisorArgv("linux", worker, "/h", "r1", BIN_DIR, socketPath, undefined, "45000");

	expect(linux.slice(0, 2)).toEqual(["systemd-run", "--user"]);
	expect(linux).toContain("--service-type=exec");
	expect(linux).toContain("--unit=gajaeway-restart-stack-r1");
	expect(linux).toContain(`--setenv=GAJAEWAY_BIN_DIR=${BIN_DIR}`);
	expect(linux).toContain(`--setenv=GAJAEWAY_SOCKET_PATH=${socketPath}`);
	expect(linux).toContain(`--setenv=${RESTART_CYCLE_SETTLE_ENV}=45000`);
	expect(linux.slice(-worker.length)).toEqual(worker);
	expect([...linux, ...worker]).not.toContain("bootout");
});

for (const engine of ["claude", "codex"]) {
	test(`restart-stack restarts only the gateway on the ${engine} engine`, async () => {
		const { home, cleanup } = await tempHome();
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine }), "utf8");
		const host = await fakeHost({ home });
		try {
			const receipt = await runRestartStack({ ...host.options, id: `${engine}-skip-broker`, trigger: "manual" });
			expect(receipt.state).toBe("ok");
			expect(receipt.steps.some((step) => step.label === "dev.gajaeway.broker")).toBe(false);
			expect(host.ran).not.toContain("dev.gajaeway.broker");
			expect(host.ran).toContain("dev.gajaeway.gateway");
		} finally {
			await host.close();
			await cleanup();
		}
	});
}

test("restart-stack retires an installed broker service for broker-free engines", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	const unitDir = join(home, "units");
	await Promise.all([mkdir(binDir, { recursive: true }), mkdir(unitDir, { recursive: true })]);
	// The broker and gateway share the gateway binary, so stale-binary cleanup
	// cannot identify the broker definition as stale.
	await writeFile(join(binDir, "gajaeway-gateway"), "stub");
	const broker = serviceSpecs().find((spec) => spec.id === "broker");
	if (!broker) throw new Error("broker service specification missing");
	const brokerUnitPath = join(unitDir, systemdUnitName(broker));
	await writeFile(brokerUnitPath, "[Unit]\n", "utf8");
	await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "claude" }), "utf8");
	const host = await fakeHost({ home, platform: "linux" });
	try {
		const receipt = await runRestartStack({
			...host.options,
			binDir,
			id: "claude-retire-broker",
			trigger: "manual",
		});
		expect(receipt.state).toBe("ok");
		expect(await Bun.file(brokerUnitPath).exists()).toBe(false);
		expect(host.ran).toContain("dev.gajaeway.broker");
		expect(host.ran).toContain("daemon-reload");
		expect(host.ran).toContain("dev.gajaeway.gateway");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("restart-stack fails when a Darwin broker-free engine leaves broker retirement unresolved", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	const agentsDir = join(home, "agents");
	await Promise.all([mkdir(binDir, { recursive: true }), mkdir(agentsDir, { recursive: true })]);
	await writeFile(join(binDir, "gajaeway-gateway"), "stub");
	await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "claude" }), "utf8");
	const broker = serviceSpecs().find((spec) => spec.id === "broker");
	if (!broker) throw new Error("broker service specification missing");
	const brokerPath = launchAgentPlistPath(broker, agentsDir);
	const serviceTarget = `gui/501/${broker.label}`;
	await writeFile(brokerPath, "<plist/>", "utf8");
	const host = await fakeHost({ home, platform: "darwin" });
	const commands: string[][] = [];
	try {
		const receipt = await runRestartStack({
			...host.options,
			binDir,
			launchAgentsDir: agentsDir,
			id: "claude-retire-broker-unresolved",
			trigger: "manual",
			runner: async (command) => {
				if (command[1] === "print" && command.at(-1) === serviceTarget) {
					commands.push([...command]);
					return 1;
				}
				if (command[1] === "bootout" && command.at(-1) === serviceTarget) {
					commands.push([...command]);
					return 3;
				}
				return host.options.runner(command);
			},
		});
		expect(receipt.state).toBe("failed");
		expect(receipt.detail).toContain("broker service retirement failed");
		expect(receipt.detail).toContain(`could not confirm retirement of ${serviceTarget}`);
		expect(receipt.steps.every((step) => step.result === "skipped")).toBe(true);
		expect(commands).toEqual([
			["launchctl", "print", serviceTarget],
			["launchctl", "bootout", serviceTarget],
		]);
		expect(await Bun.file(brokerPath).exists()).toBe(true);
		expect(host.ran).not.toContain("dev.gajaeway.gateway");
	} finally {
		await host.close();
		await cleanup();
	}
});

for (const mode of [{ agy: { serverMode: "embedded" as const } }, { agy: { attachExternalServer: true } }]) {
	test(`restart-stack skips the broker in agy mode ${JSON.stringify(mode.agy)}`, async () => {
		const { home, cleanup } = await tempHome();
		await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy", ...mode }), "utf8");
		const host = await fakeHost({ home });
		try {
			const receipt = await runRestartStack({
				...host.options,
				id: `agy-skip-broker-${Object.keys(mode.agy)[0]}`,
				trigger: "manual",
			});
			expect(receipt.state).toBe("ok");
			expect(receipt.steps.some((step) => step.label === "dev.gajaeway.broker")).toBe(false);
			expect(host.ran).not.toContain("dev.gajaeway.broker");
			expect(host.ran).toContain("dev.gajaeway.gateway");
		} finally {
			await host.close();
			await cleanup();
		}
	});
}

test("post-restart cycle settle waits for a blocked first read to clear and reports settled", async () => {
	const startMs = Date.parse("2026-12-22T10:00:00.000Z");
	const observedSince = new Date(startMs - 5_000).toISOString();
	let clock = startMs;
	let polls = 0;
	const result = await waitForCycleGates({
		probe: async () => {
			polls++;
			if (polls < 3) {
				return {
					phase: "degraded",
					gates: ["stale_session_identity"],
					gateObservations: [
						{
							gate: "stale_session_identity",
							observedSince,
							sampledAgeMs: 5_000 + polls * 1_000,
							basis: "sampled",
						},
					],
					generatedAt: new Date(clock).toISOString(),
				};
			}
			return { phase: "idle", gates: [], generatedAt: new Date(clock).toISOString() };
		},
		socketPath: "/tmp/gateway.sock",
		settleMs: 5_000,
		pollMs: 1_000,
		now: () => clock,
		monotonicNow: () => clock,
		sleep: async (ms) => {
			clock += ms;
		},
	});
	expect(result.outcome).toBe("settled");
	expect(result.polls).toBe(3);
	expect(result.waitedMs).toBe(2_000);
	expect(result.blocked).toEqual([]);
	expect(result.initiallyBlocked).toEqual([
		{
			gate: "stale_session_identity",
			observedSince,
			elapsedMs: 6_000,
			basis: "sampled",
		},
	]);
});

test("post-restart cycle settle reports a healthy first read without waiting", async () => {
	let polls = 0;
	let slept = false;
	const result = await waitForCycleGates({
		probe: async () => {
			polls++;
			return { phase: "idle", gates: [] };
		},
		socketPath: "/tmp/gateway.sock",
		settleMs: 5_000,
		pollMs: 1_000,
		now: () => 0,
		monotonicNow: () => 0,
		sleep: async () => {
			slept = true;
		},
	});
	expect(result.outcome).toBe("healthy");
	expect(polls).toBe(1);
	expect(result.polls).toBe(1);
	expect(result.waitedMs).toBe(0);
	expect(slept).toBe(false);
});

test("post-restart cycle settle fails at the deadline with blocked gate names and durations", async () => {
	const startMs = Date.parse("2026-12-22T10:00:00.000Z");
	const observedSince = new Date(startMs - 12_000).toISOString();
	let clock = startMs;
	const result = await waitForCycleGates({
		probe: async () => ({
			phase: "degraded",
			gates: ["stale_session_identity", "memory_closure_blocked"],
			gateObservations: [{ gate: "stale_session_identity", observedSince, sampledAgeMs: 12_000, basis: "sampled" }],
			generatedAt: new Date(clock).toISOString(),
		}),
		socketPath: "/tmp/gateway.sock",
		settleMs: 3_000,
		pollMs: 1_000,
		now: () => clock,
		monotonicNow: () => clock,
		sleep: async (ms) => {
			clock += ms;
		},
	});
	expect(result.outcome).toBe("blocked");
	expect(result.polls).toBe(4);
	expect(result.waitedMs).toBe(3_000);
	expect(result.blocked).toEqual([
		{ gate: "stale_session_identity", observedSince, elapsedMs: 12_000, basis: "sampled" },
		{
			gate: "memory_closure_blocked",
			observedSince: new Date(startMs).toISOString(),
			elapsedMs: 3_000,
			basis: "first-seen-during-check",
		},
	]);
	const detail = describeBlockedRestartCycle(result);
	expect(detail).toContain(`stale_session_identity (observedSince=${observedSince} elapsedMs=12000 basis=sampled)`);
	expect(detail).toContain(
		`memory_closure_blocked (observedSince=${new Date(startMs).toISOString()} elapsedMs=3000 basis=first-seen-during-check)`,
	);
});

test("post-restart cycle verification records a cleared initial gate as settled", async () => {
	const { home, cleanup } = await tempHome();
	let probes = 0;
	const observedSince = "2026-12-22T09:59:00.000Z";
	const host = await fakeHost({
		home,
		cycleProbe: async () => {
			probes++;
			if (probes === 1)
				return {
					phase: "degraded",
					gates: ["memory_closure_blocked"],
					gateObservations: [{ gate: "memory_closure_blocked", observedSince, sampledAgeMs: 60_000, basis: "sampled" }],
					generatedAt: "2026-12-22T10:00:00.000Z",
				};
			return { phase: "idle", gates: [], generatedAt: "2026-12-22T10:00:01.000Z" };
		},
	});
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "cycle-settled",
			cycleSettleMs: 5_000,
			cyclePollMs: 1_000,
		});
		expect(receipt.state).toBe("ok");
		expect(receipt.cycle?.outcome).toBe("settled");
		expect(receipt.cycle?.polls).toBe(2);
		expect(receipt.cycle?.blocked).toEqual([]);
		expect(receipt.cycle?.initiallyBlocked).toEqual([
			{ gate: "memory_closure_blocked", observedSince, elapsedMs: 60_000, basis: "sampled" },
		]);
		const rendered = renderRestartReceipt(receipt);
		expect(rendered).toContain("cycle: settled waitedMs=1000 polls=2");
		expect(rendered).toContain(
			`cycle initially blocked: memory_closure_blocked (observedSince=${observedSince} elapsedMs=60000 basis=sampled)`,
		);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("post-restart cycle verification fails on persistent gates and bounds the wait by env config", async () => {
	const { home, cleanup } = await tempHome();
	const observedSince = "2026-12-22T09:59:00.000Z";
	const host = await fakeHost({
		home,
		cycleProbe: async () => ({
			phase: "degraded",
			gates: ["stale_session_identity"],
			gateObservations: [{ gate: "stale_session_identity", observedSince, sampledAgeMs: 60_000, basis: "sampled" }],
			generatedAt: "2026-12-22T10:00:00.000Z",
		}),
	});
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "cycle-blocked",
			env: { ...host.options.env, [RESTART_CYCLE_SETTLE_ENV]: "2000" },
			cyclePollMs: 1_000,
		});
		expect(receipt.state).toBe("failed");
		expect(receipt.cycle?.outcome).toBe("blocked");
		expect(receipt.cycle?.polls).toBe(3);
		expect(receipt.cycle?.waitedMs).toBe(2_000);
		expect(receipt.detail).toContain(
			`stale_session_identity (observedSince=${observedSince} elapsedMs=60000 basis=sampled)`,
		);
		const rendered = renderRestartReceipt(receipt);
		expect(rendered).toContain("cycle: blocked waitedMs=2000 polls=3");
		expect(rendered).toContain(
			`cycle still blocked: stale_session_identity (observedSince=${observedSince} elapsedMs=60000 basis=sampled)`,
		);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("post-restart cycle settle deadline is monotonic while gate attribution keeps wall-clock time", async () => {
	const wallStart = Date.parse("2026-12-22T10:00:00.000Z");
	let wallClock = wallStart;
	let monoClock = 100;
	let stepped = false;
	const result = await waitForCycleGates({
		probe: async () => ({
			phase: "degraded",
			gates: ["memory_closure_blocked"],
			generatedAt: new Date(wallClock).toISOString(),
		}),
		socketPath: "/tmp/gateway.sock",
		settleMs: 3_000,
		pollMs: 1_000,
		now: () => wallClock,
		monotonicNow: () => monoClock,
		sleep: async (ms) => {
			monoClock += ms;
			if (!stepped) {
				stepped = true;
				wallClock -= 10_000;
			} else wallClock += ms;
		},
	});
	expect(result.outcome).toBe("blocked");
	expect(result.polls).toBe(4);
	expect(result.waitedMs).toBe(3_000);
	expect(result.blocked).toEqual([
		{
			gate: "memory_closure_blocked",
			observedSince: new Date(wallStart).toISOString(),
			elapsedMs: 0,
			basis: "first-seen-during-check",
		},
	]);
});

test("post-restart cycle probe runs only after the inherited drain is released and admits held inbound work", async () => {
	const { home, cleanup } = await tempHome();
	const observedSince = "2026-12-22T09:58:00.000Z";
	let drainHeld = true;
	const events: string[] = [];
	const host = await fakeHost({
		home,
		cycleProbe: async () => {
			events.push(`cycle-probe:${drainHeld ? "fenced" : "admitted"}`);
			if (drainHeld)
				return {
					phase: "degraded",
					gates: ["inbound_starved"],
					gateObservations: [{ gate: "inbound_starved", observedSince, sampledAgeMs: 120_000, basis: "sampled" }],
					generatedAt: "2026-12-22T10:00:00.000Z",
				};
			return { phase: "idle", gates: [], generatedAt: "2026-12-22T10:00:01.000Z" };
		},
	});
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "restart-drain-inbound",
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach") {
					events.push("drain-reattach");
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							events.push("drain-cancel");
							drainHeld = false;
						},
						close: async () => {
							events.push("drain-close");
						},
					};
				}
				events.push("drain-prepare");
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {
						events.push("prepare-cancel");
						drainHeld = false;
					},
					close: async () => {},
				};
			},
		});
		expect(receipt.state).toBe("ok");
		expect(receipt.cycle?.outcome).toBe("healthy");
		expect(receipt.cycle?.blocked).toEqual([]);
		const cancelIndex = events.indexOf("drain-cancel");
		const firstProbeIndex = events.findIndex((event) => event.startsWith("cycle-probe:"));
		expect(events).toContain("drain-reattach");
		expect(cancelIndex).toBeGreaterThanOrEqual(0);
		expect(firstProbeIndex).toBeGreaterThan(cancelIndex);
		expect(events[firstProbeIndex]).toBe("cycle-probe:admitted");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("post-restart cycle probe still fails for an unrelated gate blocked after drain release", async () => {
	const { home, cleanup } = await tempHome();
	const observedSince = "2026-12-22T09:58:00.000Z";
	let drainHeld = true;
	let probeSeenReleased = false;
	const host = await fakeHost({
		home,
		cycleProbe: async () => {
			probeSeenReleased = !drainHeld;
			return {
				phase: "degraded",
				gates: ["memory_closure_blocked"],
				gateObservations: [{ gate: "memory_closure_blocked", observedSince, sampledAgeMs: 60_000, basis: "sampled" }],
				generatedAt: "2026-12-22T10:00:00.000Z",
			};
		},
	});
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "restart-drain-unrelated-gate",
			cycleSettleMs: 0,
			cyclePollMs: 1_000,
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach")
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							drainHeld = false;
						},
						close: async () => {},
					};
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {
						drainHeld = false;
					},
					close: async () => {},
				};
			},
		});
		expect(probeSeenReleased).toBe(true);
		expect(receipt.state).toBe("failed");
		expect(receipt.cycle?.outcome).toBe("blocked");
		expect(receipt.detail).toContain(
			`memory_closure_blocked (observedSince=${observedSince} elapsedMs=60000 basis=sampled)`,
		);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("post-restart cycle wait persists a released drain before probing so a replacement gateway does not inherit it", async () => {
	const { home, cleanup } = await tempHome();
	const receiptsDuringWait: RestartReceipt[] = [];
	let probes = 0;
	let drainHeld = true;
	const host = await fakeHost({
		home,
		cycleProbe: async () => {
			probes++;
			const snapshot = await readRestartReceipt(home);
			if (snapshot === undefined) throw new Error("restart receipt disappeared during cycle wait");
			receiptsDuringWait.push(snapshot);
			// A replacement gateway booting during the wait inherits the prepared fence
			// unless the persisted receipt records that the drain was already released.
			if (
				snapshot.drainReleased !== true &&
				((snapshot.state === "running" && snapshot.drainPrepared === true) ||
					snapshot.state === "indeterminate" ||
					snapshot.drainReleasePending === true)
			)
				drainHeld = true;
			if (probes === 1) return { phase: "degraded", gates: ["inbound_starved"] };
			return { phase: "idle", gates: [] };
		},
	});
	try {
		const receipt = await runRestartStack({
			...host.options,
			id: "cycle-wait-released-drain",
			cycleSettleMs: 5_000,
			cyclePollMs: 1_000,
			prepareRestartDrain: async (_socketPath, _restartId, _trigger, prepareOptions) => {
				if (prepareOptions?.mode === "reattach")
					return {
						superseded: new AbortController().signal,
						assertActive: async () => {},
						cancel: async () => {
							drainHeld = false;
						},
						close: async () => {},
					};
				return {
					superseded: new AbortController().signal,
					assertActive: async () => {},
					cancel: async () => {},
					close: async () => {},
				};
			},
		});
		expect(probes).toBe(2);
		expect(receiptsDuringWait).toHaveLength(2);
		for (const snapshot of receiptsDuringWait) {
			expect(snapshot.state).toBe("running");
			expect(snapshot.drainPrepared).toBe(true);
			expect(snapshot.drainReleased).toBe(true);
			expect(snapshot.drainReleasePending).toBeUndefined();
		}
		expect(drainHeld).toBe(false);
		expect(receipt.state).toBe("ok");
		expect(receipt.cycle?.outcome).toBe("settled");
		expect(receipt.drainReleased).toBe(true);
	} finally {
		await host.close();
		await cleanup();
	}
});

test("post-restart cycle probe blocks a Linux update receipt with the gate diagnostic", async () => {
	const observedSince = "2026-12-22T09:59:00.000Z";
	const fixture = await runLinuxPostStopProvisionTimeout({
		cycleSettleMs: 2_000,
		cycleProbe: async () => ({
			phase: "degraded",
			gates: ["memory_closure_blocked"],
			gateObservations: [{ gate: "memory_closure_blocked", observedSince, sampledAgeMs: 60_000, basis: "sampled" }],
			generatedAt: "2026-12-22T10:00:00.000Z",
		}),
	});
	try {
		const { receipt } = fixture;
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(receipt.state).toBe("failed");
		expect(receipt.cycle?.outcome).toBe("blocked");
		expect(receipt.cycle?.polls).toBe(3);
		expect(receipt.cycle?.waitedMs).toBe(2_000);
		expect(receipt.detail).toContain(
			`memory_closure_blocked (observedSince=${observedSince} elapsedMs=60000 basis=sampled)`,
		);
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		expect(brokerStep?.detail).toBeUndefined();
	} finally {
		await fixture.releaseLeases();
		await fixture.cleanup();
	}
});

test("Darwin failed bootout with positive stop evidence and rejected bootstrap persists recovery and stops the gateway", async () => {
	const { home, cleanup } = await tempHome();
	const source = join(home, "custom-gjc-agent");
	const dataSource = join(home, "custom-gjc-data");
	await mkdir(source);
	await mkdir(dataSource);
	await writeFile(
		join(home, "broker", "provision", "manifest.json"),
		`${JSON.stringify({ version: 3, genId: "gen123", source, dataSource, entries: {} })}\n`,
		{ mode: 0o600 },
	);
	const commands: string[][] = [];
	let brokerRunning = true;
	let gatewayRunning = true;
	let drainCancelled = false;
	let drainClosed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "darwin-failed-bootout-start-rejected",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.broker")) {
						brokerRunning = false;
						return 3;
					}
					if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) {
						gatewayRunning = false;
						return 0;
					}
					return 0;
				}
				if (command.includes("provision")) return 0;
				if (command[1] === "bootstrap") return 3;
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => DEPLOYED_AT,
			verifyTimeoutMs: 100,
			pollMs: 10,
			sleep: async () => {},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {},
				cancel: async () => {
					drainCancelled = true;
				},
				close: async () => {
					drainClosed = true;
				},
			}),
		});
		expect(commands.some((command) => command.includes("provision"))).toBe(true);
		expect(commands.some((command) => command[1] === "bootstrap")).toBe(true);
		expect(commands).toContainEqual(["launchctl", "bootout", "gui/501/dev.gajaeway.gateway"]);
		expect(gatewayRunning).toBe(false);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).toContain("unverified gateway stopped");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("exited with status 3");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(drainCancelled).toBe(false);
		expect(drainClosed).toBe(true);
		expect((await readRestartReceipt(home))?.state).toBe("indeterminate");
	} finally {
		await cleanup();
	}
});

test("Darwin failed bootout with positive stop evidence and provision timeout records committed recovery and stops the gateway", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	let brokerRunning = true;
	let gatewayRunning = true;
	let activeAssertions = 0;
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "darwin-failed-bootout-provision-timeout",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			commandTimeoutMs: 20,
			verifyTimeoutMs: 100,
			pollMs: 10,
			sleep: async () => {},
			binaryModifiedAt: async () => DEPLOYED_AT,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					activeAssertions++;
				},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
			runner: async (command, runOptions) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.gateway")) {
						gatewayRunning = false;
						return 0;
					}
					if (command.at(-1)?.endsWith("/dev.gajaeway.broker")) {
						brokerRunning = false;
						return 3;
					}
					return 0;
				}
				if (command.includes("provision")) {
					const signal = runOptions?.signal;
					if (signal === undefined) throw new Error("missing provision timeout signal");
					return new Promise<number>((_, reject) => {
						const abort = () => reject(signal.reason ?? new Error("aborted"));
						if (signal.aborted) abort();
						else signal.addEventListener("abort", abort, { once: true });
					});
				}
				if (command[1] === "bootstrap") throw new Error("must not bootstrap after provision timeout");
				return 0;
			},
		});
		expect(commands).toEqual([
			["launchctl", "bootout", "gui/501/dev.gajaeway.broker"],
			[join(BIN_DIR, "gajaeway-gateway"), "broker-agent", "provision", "--mode", "update", "--lease-wait-ms", "35000"],
			["launchctl", "bootout", "gui/501/dev.gajaeway.gateway"],
		]);
		expect(activeAssertions).toBe(3);
		expect(gatewayRunning).toBe(false);
		expect(cancelled).toBe(false);
		expect(closed).toBe(true);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("command timed out after 20ms");
		expect(receipt.detail).toContain("full-stack operator recovery");
		expect(receipt.detail).toContain("unverified gateway stopped");
		expect(receipt.drainPrepared).toBe(true);
		expect(receipt.drainReleasePending).toBeUndefined();
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("command timed out after 20ms");
		expect(brokerStep?.exitStatus).toBeUndefined();
		expect(brokerStep?.agentSync).toBeUndefined();
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toContain("command timed out after 20ms");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		const persisted = await readRestartReceipt(home);
		expect(persisted).toEqual(receipt);
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		const gatewayLease = await acquireLease(home, "gateway");
		try {
			await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
				"full-stack broker recovery requires stopping the unverified gateway before releasing its drain",
			);
		} finally {
			await gatewayLease.release();
		}
		expect(await readRestartReceipt(home)).toEqual(receipt);
	} finally {
		await cleanup();
	}
});

test("Darwin stopped-probe pending owner restart before provision onStart keeps the transfer and startup fenced", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	const drainController = new AbortController();
	let brokerRunning = true;
	let assertActiveCalls = 0;
	let persistedAtProvisionAssert: RestartReceipt | undefined;
	let transferOnlyCalls = 0;
	let drainClosed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "darwin-stopped-probe-pending-owner-before-onstart",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			verifyTimeoutMs: 100,
			pollMs: 10,
			sleep: async () => {},
			binaryModifiedAt: async () => DEPLOYED_AT,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			prepareRestartDrain: async () => ({
				superseded: drainController.signal,
				assertActive: async () => {
					assertActiveCalls++;
					if (assertActiveCalls === 2) {
						persistedAtProvisionAssert = await readRestartReceipt(home);
						throw new ProtocolError("verb_failed", "restart drain is being superseded by an owner restart");
					}
				},
				cancel: async (cancelOptions) => {
					expect(cancelOptions).toEqual({ transferOnly: true });
					transferOnlyCalls++;
					return "transferred";
				},
				close: async () => {
					drainClosed = true;
				},
			}),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.broker")) {
						brokerRunning = false;
						return 3;
					}
					throw new Error("must not run other service commands before transfer");
				}
				throw new Error(`provision must not start before the drain assertion: ${command.join(" ")}`);
			},
		});
		expect(commands).toEqual([["launchctl", "bootout", "gui/501/dev.gajaeway.broker"]]);
		expect(assertActiveCalls).toBe(2);
		const persistedBrokerAtAssert = persistedAtProvisionAssert?.steps.find(
			(step) => step.label === "dev.gajaeway.broker",
		);
		expect(persistedBrokerAtAssert?.brokerRecoveryState).toBe("recovery_required");
		expect(transferOnlyCalls).toBe(1);
		expect(drainClosed).toBe(true);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.drainTransferred).toBe(true);
		expect(receipt.drainReleasePending).toBeUndefined();
		expect(receipt.detail).toContain("handed off to an owner restart");
		expect(receipt.detail).toContain("full-stack operator recovery");
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("superseded by an owner restart");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(await readRestartReceipt(home)).toEqual(receipt);
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		const gatewayLease = await acquireLease(home, "gateway");
		try {
			await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
				"full-stack broker recovery requires stopping the unverified gateway before releasing its drain",
			);
		} finally {
			await gatewayLease.release();
		}
		expect(await readRestartReceipt(home)).toEqual(receipt);
	} finally {
		drainController.abort();
		await cleanup();
	}
});

test.each([
	0, 1, 3,
] as const)("Darwin failed bootout with positive stop evidence and supersession during provision exit %s retains committed recovery", async (provisionStatus) => {
	const { home, cleanup } = await tempHome();
	const commands: string[][] = [];
	const drainController = new AbortController();
	let brokerRunning = true;
	const gatewayRunning = true;
	let transferOnlyCalls = 0;
	let persistedBeforeTransfer: RestartReceipt | undefined;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: `darwin-failed-bootout-provision-superseded-${provisionStatus}`,
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			verifyTimeoutMs: 100,
			pollMs: 10,
			sleep: async () => {},
			binaryModifiedAt: async () => DEPLOYED_AT,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : STOPPED;
				if (label === "dev.gajaeway.gateway") return gatewayRunning ? { pid: process.pid } : STOPPED;
				return STOPPED;
			},
			prepareRestartDrain: async () => ({
				superseded: drainController.signal,
				assertActive: async () => {},
				cancel: async (cancelOptions) => {
					expect(cancelOptions).toEqual({ transferOnly: true });
					transferOnlyCalls++;
					persistedBeforeTransfer = await readRestartReceipt(home);
					throw new Error("gateway did not confirm restart-drain ownership transfer");
				},
				close: async () => {
					closed = true;
				},
			}),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					if (command.at(-1)?.endsWith("/dev.gajaeway.gateway"))
						throw new Error("must not fail-closed the gateway on supersession");
					if (command.at(-1)?.endsWith("/dev.gajaeway.broker")) {
						brokerRunning = false;
						return 3;
					}
					return 0;
				}
				if (command.includes("provision")) {
					drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
					return provisionStatus;
				}
				if (command[1] === "bootstrap") throw new Error("must not bootstrap after superseded provision");
				return 0;
			},
		});
		expect(commands).toEqual([
			["launchctl", "bootout", "gui/501/dev.gajaeway.broker"],
			[join(BIN_DIR, "gajaeway-gateway"), "broker-agent", "provision", "--mode", "update", "--lease-wait-ms", "35000"],
		]);
		expect(gatewayRunning).toBe(true);
		expect(transferOnlyCalls).toBe(1);
		expect(closed).toBe(true);
		expect(persistedBeforeTransfer?.state).toBe("indeterminate");
		const persistedBrokerBeforeTransfer = persistedBeforeTransfer?.steps.find(
			(step) => step.label === "dev.gajaeway.broker",
		);
		expect(persistedBrokerBeforeTransfer?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("ownership transfer failed");
		expect(receipt.drainTransferred).toBeUndefined();
		expect(receipt.drainReleasePending).toBeUndefined();
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("superseded");
		expect(brokerStep?.agentSync?.exitStatus).toBe(provisionStatus);
		if (provisionStatus === 1 || provisionStatus === 3)
			expect(brokerStep?.agentSync?.error).toBe(`broker-agent provision exited with status ${provisionStatus}`);
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(await readRestartReceipt(home)).toEqual(receipt);
		await expect(launchRestartStack({ home, platform: "darwin", worker: ["/bin/true"] })).rejects.toThrow(
			"full-stack broker recovery is required before another restart",
		);
		const gatewayLease = await acquireLease(home, "gateway");
		try {
			await expect(recoverRestartStack({ home, confirmServiceManagerSettled: true })).rejects.toThrow(
				"full-stack broker recovery requires stopping the unverified gateway before releasing its drain",
			);
		} finally {
			await gatewayLease.release();
		}
		expect(await readRestartReceipt(home)).toEqual(receipt);
	} finally {
		drainController.abort();
		await cleanup();
	}
});

test("manual pending-owner rejection after an accepted broker start hands off the drain", async () => {
	const { home, cleanup } = await tempHome();
	const host = await fakeHost({ home, platform: "linux" });
	let assertActiveCalls = 0;
	let transferOnlyCalls = 0;
	let drainClosed = false;
	try {
		const receipt = await runRestartStack({
			...host.options,
			platform: "linux",
			trigger: "manual",
			id: "manual-pending-owner-after-broker-start",
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					assertActiveCalls++;
					if (assertActiveCalls === 2)
						throw new ProtocolError("verb_failed", "restart drain is being superseded by an owner restart");
				},
				cancel: async (cancelOptions) => {
					expect(cancelOptions).toEqual({ transferOnly: true });
					transferOnlyCalls++;
				},
				close: async () => {
					drainClosed = true;
				},
			}),
		});
		expect(assertActiveCalls).toBeGreaterThanOrEqual(2);
		expect(host.ran).toEqual(["dev.gajaeway.broker"]);
		expect(transferOnlyCalls).toBe(1);
		expect(drainClosed).toBe(true);
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		expect(gatewayStep?.result).toBe("failed");
		expect(gatewayStep?.detail).toContain("superseded by an owner restart");
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("handed off to an owner restart");
		expect(receipt.drainTransferred).toBe(true);
		expect(receipt.drainReleasePending).toBeUndefined();
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("ok");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
	} finally {
		await host.close();
		await cleanup();
	}
});

test("supersession after a verified gateway failure clears pending drain release and permits launch", async () => {
	const { home, cleanup } = await tempHome();
	const drainController = new AbortController();
	let brokerLease: Lease | undefined;
	let gatewayLease: Lease | undefined;
	let transferOnlyCalls = 0;
	let receiptObservedAtHandoff: RestartReceipt | undefined;
	try {
		brokerLease = await acquireLease(home, "broker");
		const receipt = await runRestartStack({
			home,
			id: "manual-gateway-verified-pending-supersession",
			trigger: "manual",
			platform: "linux",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			unitDir: join(home, "units"),
			binaryModifiedAt: async () => DEPLOYED_AT,
			isServiceInstalled: async (label) =>
				label === "dev.gajaeway.broker" || label === "dev.gajaeway.gateway" || label === "dev.gajaeway.adapter-discord",
			runner: async (command) => {
				if (command.includes("gajaeway-broker.service")) {
					await brokerLease?.release();
					brokerLease = await acquireLease(home, "broker");
					return 0;
				}
				if (command.includes("gajaeway-gateway.service")) {
					gatewayLease = await acquireLease(home, "gateway");
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker" && brokerLease !== undefined) return { pid: process.pid };
				if (label === "dev.gajaeway.gateway" && gatewayLease !== undefined) return { pid: process.pid };
				if (label === "dev.gajaeway.adapter-discord") {
					if (gatewayLease !== undefined && !drainController.signal.aborted)
						drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
					return STOPPED;
				}
				return STOPPED;
			},
			verifyTimeoutMs: 100,
			pollMs: 10,
			sleep: async (ms) => {
				await Bun.sleep(ms);
			},
			prepareRestartDrain: async () => ({
				superseded: drainController.signal,
				assertActive: async () => {},
				cancel: async (cancelOptions) => {
					expect(cancelOptions).toEqual({ transferOnly: true });
					transferOnlyCalls++;
					receiptObservedAtHandoff = await readRestartReceipt(home);
					return "transferred";
				},
				close: async () => {},
			}),
		});
		expect(transferOnlyCalls).toBe(1);
		expect(receiptObservedAtHandoff?.state).toBe("failed");
		expect(
			receiptObservedAtHandoff?.steps.some((step) => step.label === "dev.gajaeway.gateway" && step.result === "ok"),
		).toBe(true);
		expect(receiptObservedAtHandoff?.drainReleasePending).toBe(true);
		expect(receipt.state).toBe("failed");
		expect(receipt.detail).toContain("handed off to an owner restart");
		expect(receipt.drainTransferred).toBe(true);
		expect(receipt.drainReleasePending).toBeUndefined();
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.brokerRecoveryState).toBeUndefined();
		const persisted = await readRestartReceipt(home);
		expect(persisted).toEqual(receipt);
		const launched = await launchRestartStack({
			home,
			platform: "darwin",
			worker: [process.execPath, "-e", "process.exit(0)"],
		});
		expect(launched.receipt.id).not.toBe(receipt.id);
	} finally {
		await gatewayLease?.release();
		await brokerLease?.release();
		await cleanup();
	}
});
