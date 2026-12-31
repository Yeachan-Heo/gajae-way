import { expect, spyOn, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readdir, readFile, readlink, rm, symlink, writeFile } from "node:fs/promises";

import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease, type Lease, type LeaseName, leaseHeld } from "@gajae-gateway/home";
import { ProtocolError } from "@gajae-gateway/protocol";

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
		const leaseName = LEASES[id];
		if (leaseName !== undefined) {
			await leases.get(leaseName)?.release();
			leases.set(leaseName, await acquireLease(options.home, leaseName));
		}
		const spec = serviceSpecs().find((candidate) => candidate.id === id);
		if (spec !== undefined && id === "admin") pids.set(spec.label, (pids.get(spec.label) ?? 0) + 1);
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
				if (label === options.fail) return 3;
				if (options.platform === "linux" && spec?.id === "gateway") {
					for (const candidate of serviceSpecs()) await restart(candidate.id);
				} else if (spec !== undefined && !options.stuck?.has(label)) await restart(spec.id);
				return 0;
			},
			probe: async (label: string) => {
				const pid = pids.get(label);
				return pid === undefined ? undefined : { pid };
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
				"gateway lease is still held but its socket is unavailable",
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
				cancel: async () => {
					expect(commandFinished).toBe(true);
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
		expect(receipt.state).toBe("failed");
		expect(receipt.steps[0]?.detail).toContain("owner restart requested");
		expect(receipt.steps.slice(1).every((step) => step.result === "skipped")).toBe(true);
		expect(drainCancelled).toBe(true);
		expect(drainClosed).toBe(true);
		expect(commands).toHaveLength(1);
	} finally {
		finishCommand.resolve();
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
		expect(receipt.state).toBe("failed");
		expect(receipt.steps[1]?.detail).toContain("restart drain ownership was transferred");
		expect(assertions).toBe(2);
		expect(cancelled).toBe(true);
		expect(closed).toBe(true);
		expect(host.ran).toEqual(["dev.gajaeway.broker"]);
		expect(receipt.steps.slice(2).every((step) => step.result === "skipped")).toBe(true);
	} finally {
		await host.close();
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
				probe: async () => undefined,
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
			probe: async () => undefined,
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
			probe: async () => undefined,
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
		let running = true;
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
						await brokerLease?.release();
						brokerLease = undefined;
						running = false;
						return 0;
					}
					if (command[1] === "bootstrap") {
						brokerLease = await acquireLease(home, "broker");
						running = true;
						return 0;
					}
					return 0;
				},
				probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : undefined),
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
			if (provisionStatus === 0 || provisionStatus === 1 || provisionStatus === 3) {
				expect(receipt.state).toBe("ok");
				expect(commands.at(-1)?.[1]).toBe("bootstrap");
				expect(brokerStep?.result).toBe("ok");
				expect(brokerStep?.agentSync?.error).toBe(
					provisionStatus === 0 ? undefined : `broker-agent provision exited with status ${provisionStatus}`,
				);
			} else {
				expect(receipt.state).toBe("failed");
				expect(commands.some((command) => command[1] === "bootstrap")).toBe(false);
				expect(brokerStep?.result).toBe("failed");
				expect(brokerStep?.agentSync?.error).toBe("broker_agent_unrecoverable");
				expect(brokerStep?.detail).toContain("broker left stopped");
			}
		} finally {
			await brokerLease?.release();
			await cleanup();
		}
	}
});

test.each([
	1, 3,
] as const)("update restart starts and verifies an intact v3 broker after recoverable provisioning status %s", async (provisionStatus) => {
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
	let running = true;
	const commands: string[][] = [];
	try {
		const receipt = await runRestartStack({
			home,
			id: `update-v3-restore-${provisionStatus}`,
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
					await brokerLease?.release();
					brokerLease = undefined;
					running = false;
					return 0;
				}
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(home, "broker");
					running = true;
					return 0;
				}
				return 0;
			},
			probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : undefined),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});
		expect(receipt.state).toBe("ok");
		expect(
			commands.map((command) => (command.includes("provision") ? "provision" : (command[1] ?? command[0]))),
		).toEqual(["bootout", "provision", "bootstrap"]);
		expect(receipt.steps[0]?.result).toBe("ok");
		expect(receipt.steps[0]?.agentSync?.exitStatus).toBe(provisionStatus);
	} finally {
		await brokerLease?.release();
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
			probe: async (label) => (label === "dev.gajaeway.broker" ? { pid: process.pid } : undefined),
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
			probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : undefined),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});
		expect(receipt.state).toBe("ok");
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
		).toEqual(["bootout", "provision", "bootstrap"]);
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
			probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : undefined),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});
		expect(receipt.state).toBe("ok");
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
			probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : undefined),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});
		expect(receipt.state).toBe("ok");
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
			probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : undefined),
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});
		expect(receipt.state).toBe("failed");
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
			probe: async (label) => (label === "dev.gajaeway.broker" && running ? { pid: process.pid } : undefined),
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
			probe: async () => undefined,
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
		const script = `import { writeFile } from "node:fs/promises";\nimport { main } from ${JSON.stringify(join(import.meta.dir, "../src/main.ts"))};\nconst commands = [];\nawait main(["ops", "restart-stack", "--run", ${JSON.stringify(launched.receipt.id)}], {\n\trestartStack: { run: {\n\t\tplatform: "darwin",\n\t\tuid: 501,\n\t\tenv: process.env,\n\t\tprepareRestartDrain: async () => undefined,\n\t\tisServiceInstalled: async (label) => label === "dev.gajaeway.broker",\n\t\tprobe: async () => undefined,\n\t\tbinaryModifiedAt: async () => ${DEPLOYED_AT},\n\t\tverifyTimeoutMs: 10,\n\t\tpollMs: 1,\n\t\tsleep: async () => {},\n\t\trunner: async (command) => {\n\t\t\tcommands.push([...command]);\n\t\t\treturn command[1] === "kickstart" ? 1 : 0;\n\t\t},\n\t} },\n});\nawait writeFile(${JSON.stringify(commandsPath)}, JSON.stringify(commands));\nprocess.exit(process.exitCode ?? 0);`;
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
					return pid === undefined ? undefined : { pid };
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
			probe: async (label) => (label === "dev.gajaeway.broker" ? { pid: process.pid } : undefined),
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
			probe: async () => undefined,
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
			probe: async (label) =>
				label === "dev.gajaeway.broker" || label === "dev.gajaeway.adapter-discord" ? { pid: process.pid } : undefined,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker" || label === "dev.gajaeway.adapter-discord",
			binaryModifiedAt: async () => Date.now() - 1000,
			verifyTimeoutMs: 100,
			sleep: async () => {},
		});

		expect(brokerSawNewPin).toBe(true);
		// The adapter kickstart exits 1 and the lease has no owner: failed, not stale.
		expect(receipt.state).toBe("failed");
		const failedAdapter = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(failedAdapter?.result).toBe("failed");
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
				// Any broker step command that fails leaves the new broker unstarted.
				if (joined.includes("dev.gajaeway.broker") && !joined.includes("bootout")) return 1;
				return 0;
			},
			probe: async () => undefined,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
		});

		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("exited with status 1");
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
			probe: async (label) => (label === "dev.gajaeway.broker" ? { pid: process.pid } : undefined),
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
			probe: async () => undefined,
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
			probe: async () => undefined,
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

test("broker restart restores and verifies the broker when drain fails after a successful stop", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions (unchanged pin)
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const version = "0.19.0";

	const versionDir = join(gjcPrefix, version, "bin");
	await mkdir(versionDir, { recursive: true });
	await writeFile(join(versionDir, "gjc"), `gjc ${version}`);

	const currentLink = join(gjcPrefix, "current");
	await symlink(version, currentLink, "dir");

	// Create the binary and provision manifest
	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");
	await mkdir(join(home, "broker", "provision"), { recursive: true });
	await writeFile(join(home, "broker", "provision", "manifest.json"), "{}");

	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	const commands: string[][] = [];
	let brokerStopped = false;
	let brokerRunning = true;
	let assertActiveCallsSinceStop = 0;
	let clock = Date.now();

	try {
		const receipt = await runRestartStack({
			home,
			id: "update-drain-after-stop",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			// Mock service runner: track stop command and provision never reaches runner
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					brokerStopped = true;
					brokerRunning = false;
					assertActiveCallsSinceStop = 0;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command[1] === "bootstrap") {
					brokerLease = await acquireLease(home, "broker");
					// The broker owns the lease before the manager acknowledges bootstrap.
					clock = Date.now() + 1_000;
					brokerRunning = true;
					return 0;
				}
				return 0;
			},
			// Mock probe: broker starts alive, drain assertion changes response
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") {
					return brokerRunning ? { pid: process.pid } : undefined;
				}
				return undefined;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms: number) => {
				clock += ms;
			},
			binaryModifiedAt: async () => clock - 10_000, // Binary modified 10 seconds before restart
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			// Mock drain that succeeds initially, but fails on assertion after stop
			prepareRestartDrain: async () => {
				const drainController = new AbortController();
				const obj = {
					superseded: drainController.signal,
					assertActive: async () => {
						if (brokerStopped) {
							assertActiveCallsSinceStop++;
							// Fail on the first assertion after stop (provision command)
							if (assertActiveCallsSinceStop === 1) {
								throw new Error("persona turn delivery was not confirmed before the restart drain deadline");
							}
						}
					},
					cancel: async () => {},
					close: async () => {},
				};
				return obj;
			},
		});

		// Verify that broker stop succeeded
		const stopCommand = commands.find((cmd) => cmd[1] === "bootout");
		expect(stopCommand).toBeDefined();

		// Verify that provision never ran (drain failed before provision)
		const provisionCommand = commands.find((cmd) => cmd.includes("provision"));
		expect(provisionCommand).toBeUndefined();

		// Verify receipt shows failure with original drain error
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(receipt.state).toBe("failed");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("persona turn delivery was not confirmed");

		// Verify broker is restored and verification passes:
		// - Broker should be restored (restarted with bootstrap)
		// - The receipt detail should record the original failure AND the recovery result
		const bootstrapCommand = commands.find((cmd) => cmd[1] === "bootstrap");
		expect(bootstrapCommand).toBeDefined();
		expect(brokerRunning).toBe(true);
		// The detail should record both the original failure and the recovery success
		expect(brokerStep?.detail).toContain("persona turn delivery was not confirmed");
		expect(brokerStep?.detail).toContain("recovered");
		expect(brokerStep?.brokerRecoveryState).toBe("recovered");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("post-stop provision assertion timeout recovers the broker and finishes the gateway restart", async () => {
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
					assertTerminalDeliveries: async () => {},
					cancel: async () => {},
					close: async () => {},
				};
			},
		});

		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		expect(commands.some((command) => command[1] === "bootout")).toBe(true);
		expect(commands.some((command) => command.includes("provision"))).toBe(false);
		expect(commands.some((command) => command[1] === "bootstrap")).toBe(true);
		expect(commands.some((command) => command.join(" ").includes("dev.gajaeway.gateway"))).toBe(true);
		expect(brokerStep?.brokerRecoveryState).toBe("recovered");
		expect(brokerStep?.detail).toContain("broker recovered and verified");
		expect(receipt.state).toBe("failed");
		// The old gateway must not remain active beside the recovered broker and new pin.
		expect(gatewayStep?.result).toBe("ok");
		expect(postStopAsserts).toBe(1);
		expect(await readlink(currentLink)).toBe(newVersion);
	} finally {
		await brokerLease?.release();
		await gatewayLease?.release();
		await cleanup();
	}
});

async function runLinuxPostStopProvisionTimeout(
	options: {
		gatewayFails?: boolean;
		terminalDeliveriesUnsettled?: boolean;
		cycleProbe?: CycleGateProbe;
		cycleSettleMs?: number;
	} = {},
) {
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
					adapterLease = await acquireLease(home, "adapter-discord");
					return options.gatewayFails ? 1 : 0;
				}
				if (joined.includes("gajaeway-discord")) {
					adapterLease = await acquireLease(home, "adapter-discord");
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") return brokerRunning ? { pid: process.pid } : undefined;
				if (label === "dev.gajaeway.gateway") return gatewayLease === undefined ? undefined : { pid: process.pid };
				if (label === "dev.gajaeway.adapter-discord")
					return adapterLease === undefined ? undefined : { pid: process.pid };
				return undefined;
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

test("post-stop provision assertion timeout on Linux systemd recovers the broker and finishes gateway and adapter restarts", async () => {
	const fixture = await runLinuxPostStopProvisionTimeout();
	try {
		const { receipt, commands, gatewayReceiptAtRestart, reattachReceiptAtRelease, home } = fixture;
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		const adapterStep = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(commands).toContainEqual(["systemctl", "--user", "stop", "gajaeway-broker.service"]);
		expect(commands.some((command) => command.includes("provision"))).toBe(false);
		expect(commands).toContainEqual(["systemctl", "--user", "start", "gajaeway-broker.service"]);
		expect(commands).toContainEqual(["systemctl", "--user", "restart", "gajaeway-gateway.service"]);
		expect(brokerStep?.brokerRecoveryState).toBe("recovered");
		expect(brokerStep?.detail).toContain("broker recovered and verified");
		// The new gateway must boot under the durable drain fence while the stack restarts.
		expect(gatewayReceiptAtRestart?.state).toBe("running");
		expect(gatewayReceiptAtRestart?.drainPrepared).toBe(true);
		expect(
			gatewayReceiptAtRestart?.steps.find((step) => step.label === "dev.gajaeway.broker")?.brokerRecoveryState,
		).toBe("recovered");
		expect(receipt.state).toBe("failed");
		// The failed receipt stays recovery-eligible until the replacement gateway confirms drain cancel.
		expect(reattachReceiptAtRelease?.state).toBe("failed");
		expect(reattachReceiptAtRelease?.drainReleasePending).toBe(true);
		expect(fixture.reattachCancels).toBe(1);
		expect(receipt.drainReleasePending).toBeUndefined();
		expect((await readRestartReceipt(home))?.drainReleasePending).toBeUndefined();
		expect(gatewayStep?.result).toBe("ok");
		expect(adapterStep?.result).toBe("ok");
		expect(receipt.cycle?.outcome).toBe("healthy");
		expect(fixture.postStopAsserts).toBe(1);
		expect(fixture.terminalDeliveryChecks).toBe(1);
		expect(await readlink(fixture.currentLink)).toBe(fixture.newVersion);
	} finally {
		await fixture.releaseLeases();
		await fixture.cleanup();
	}
});

test("gateway restart failure during recovered-broker continuation becomes indeterminate and skips remaining steps", async () => {
	const fixture = await runLinuxPostStopProvisionTimeout({ gatewayFails: true });
	try {
		const { receipt, gatewayReceiptAtRestart } = fixture;
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		const adapterStep = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(gatewayReceiptAtRestart?.state).toBe("running");
		expect(gatewayReceiptAtRestart?.drainPrepared).toBe(true);
		expect(gatewayStep?.result).toBe("failed");
		expect(adapterStep?.result).toBe("skipped");
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("gateway restart did not verify");
		expect(fixture.postStopAsserts).toBe(1);
	} finally {
		await fixture.releaseLeases();
		await fixture.cleanup();
	}
});

test("recovered-broker continuation preserves the terminal-delivery ACK barrier before gateway restart", async () => {
	const fixture = await runLinuxPostStopProvisionTimeout({ terminalDeliveriesUnsettled: true });
	try {
		const { receipt, commands } = fixture;
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		const adapterStep = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(brokerStep?.brokerRecoveryState).toBe("recovered");
		expect(fixture.postStopAsserts).toBe(1);
		expect(fixture.terminalDeliveryChecks).toBe(1);
		expect(fixture.gatewayReceiptAtRestart).toBeUndefined();
		expect(commands).not.toContainEqual(["systemctl", "--user", "restart", "gajaeway-gateway.service"]);
		expect(gatewayStep?.result).toBe("failed");
		expect(gatewayStep?.detail).toContain("terminal delivery acknowledgement was not confirmed");
		expect(adapterStep?.result).toBe("skipped");
		expect(receipt.state).toBe("failed");
		expect(receipt.drainReleasePending).toBeUndefined();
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
							if (options.supportsTerminalDeliveries === true) {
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

test("base-gateway-to-head-CLI update falls back to prepare terminal-delivery barrier and completes the gateway restart", async () => {
	const fixture = await runBaseGatewayUpdate();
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
		expect(brokerStep?.brokerRecoveryState).toBe("recovered");
		expect(commands).toContainEqual(["systemctl", "--user", "restart", "gajaeway-gateway.service"]);
		expect(gatewayStep?.result).toBe("ok");
		expect(gatewayReceiptAtRestart?.state).toBe("running");
		expect(gatewayReceiptAtRestart?.drainPrepared).toBe(true);
		expect(receipt.state).toBe("failed");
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

test("base-gateway-to-head-CLI update fails closed when the fallback prepare terminal-delivery barrier is unsettled", async () => {
	const fixture = await runBaseGatewayUpdate({ terminalDeliveriesUnsettled: true });
	try {
		const { receipt, commands, gateway } = fixture;
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		const gatewayStep = receipt.steps.find((step) => step.label === "dev.gajaeway.gateway");
		const adapterStep = receipt.steps.find((step) => step.label === "dev.gajaeway.adapter-discord");
		expect(brokerStep?.brokerRecoveryState).toBe("recovered");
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
		expect(receipt.state).toBe("failed");
		expect(receipt.drainReleasePending).toBeUndefined();
	} finally {
		await fixture.cleanup();
	}
});

test("head-gateway terminalDeliveries RPC is used directly without the prepare fallback", async () => {
	const fixture = await runBaseGatewayUpdate({ supportsTerminalDeliveries: true });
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
		expect(receipt.state).toBe("failed");
		expect(receipt.drainReleasePending).toBeUndefined();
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

test("a missing launchd job after failed bootout is not a confirmed stop for drain recovery", async () => {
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
			probe: async () => undefined,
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
		expect(receipt.state).toBe("failed");
		const broker = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(broker?.detail).toContain("drain rejected before provision");
		expect(broker?.brokerRecoveryState).toBe("not_attempted");
	} finally {
		await cleanup();
	}
});

test("a timed-out launchd broker restore retains the drain and persists the restart fence", async () => {
	const { home, cleanup } = await tempHome();
	const commands: string[] = [];
	let cancelled = false;
	let closed = false;
	try {
		const receipt = await runRestartStack({
			home,
			id: "restore-timeout",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			commandTimeoutMs: 20,
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			probe: async () => undefined,
			runner: async (command, options) => {
				commands.push(command[1] ?? "");
				if (command[1] !== "bootstrap") return 0;
				const signal = options?.signal;
				if (!signal) throw new Error("missing restore timeout signal");
				return new Promise<number>((_, reject) => {
					signal.addEventListener("abort", () => reject(signal.reason), { once: true });
				});
			},
			prepareRestartDrain: async () => ({
				superseded: new AbortController().signal,
				assertActive: async () => {
					if (commands.includes("bootout")) throw new Error("drain rejected after stop");
				},
				cancel: async () => {
					cancelled = true;
				},
				close: async () => {
					closed = true;
				},
			}),
		});
		expect(commands).toEqual(["bootout", "bootstrap"]);
		expect(receipt.state).toBe("indeterminate");
		expect(receipt.detail).toContain("drain rejected after stop");
		expect(receipt.detail).toContain("launchd operation could not be confirmed");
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

test.each([
	"signal abort",
	"gateway RPC rejection",
])("superseded drain skips broker recovery: %s", async (supersession) => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions (unchanged pin)
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const version = "0.19.0";

	const versionDir = join(gjcPrefix, version, "bin");
	await mkdir(versionDir, { recursive: true });
	await writeFile(join(versionDir, "gjc"), `gjc ${version}`);

	const currentLink = join(gjcPrefix, "current");
	await symlink(version, currentLink, "dir");

	// Create the binary and provision manifest
	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");
	await mkdir(join(home, "broker", "provision"), { recursive: true });
	await writeFile(join(home, "broker", "provision", "manifest.json"), "{}");

	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	const commands: string[][] = [];
	let brokerStopped = false;
	let brokerRunning = true;
	let clock = Date.now();
	let drainCancelled = false;
	const drainController = new AbortController();

	try {
		const receipt = await runRestartStack({
			home,
			id: "update-superseded-drain",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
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
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") {
					return brokerRunning ? { pid: process.pid } : undefined;
				}
				return undefined;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms: number) => {
				clock += ms;
			},
			binaryModifiedAt: async () => clock - 10_000,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			prepareRestartDrain: async () => {
				const obj = {
					superseded: drainController.signal,
					assertActive: async () => {
						if (brokerStopped) {
							if (supersession === "gateway RPC rejection") {
								throw new ProtocolError("verb_failed", "restart drain is being superseded by an owner restart");
							}
							// Abort with superseded error after stop
							drainController.abort(new Error("gateway restart drain was superseded by an owner restart"));
							throw new Error("gateway restart drain was superseded by an owner restart");
						}
					},
					cancel: async () => {
						drainCancelled = true;
					},
					close: async () => {},
				};
				return obj;
			},
		});

		// Verify that broker stop succeeded
		const stopCommand = commands.find((cmd) => cmd[1] === "bootout");
		expect(stopCommand).toBeDefined();

		// Verify that bootstrap was NOT called (recovery should not be attempted for superseded)
		const bootstrapCommand = commands.find((cmd) => cmd[1] === "bootstrap");
		expect(bootstrapCommand).toBeUndefined();

		// Verify receipt shows failure
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(receipt.state).toBe("failed");
		expect(brokerStep?.result).toBe("failed");
		expect(brokerStep?.detail).toContain("superseded");
		// Recovery should NOT have been attempted
		expect(brokerStep?.brokerRecoveryState).not.toBe("recovered");
		expect(drainCancelled).toBe(true);
		expect(drainController.signal.aborted).toBe(supersession === "signal abort");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("drain recovery starts and keeps the gjc pin required by the installed broker host", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions (CHANGED pin: old 0.19.0 -> new 0.20.0)
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const oldVersion = "0.19.0";
	const newVersion = "0.20.0";

	for (const v of [oldVersion, newVersion]) {
		const versionDir = join(gjcPrefix, v, "bin");
		await mkdir(versionDir, { recursive: true });
		await writeFile(join(versionDir, "gjc"), `gjc ${v}`);
	}

	const currentLink = join(gjcPrefix, "current");
	await symlink(oldVersion, currentLink, "dir");

	// Create the binary and provision manifest
	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");
	await mkdir(join(home, "broker", "provision"), { recursive: true });
	await writeFile(join(home, "broker", "provision", "manifest.json"), "{}");
	await writeFile(join(binDir, "package.json"), JSON.stringify({ gjc: { version: newVersion } }));

	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	const commands: string[][] = [];
	let bootstrapPin: string | undefined;
	let brokerStopped = false;
	let brokerRunning = true;
	let assertActiveCallsSinceStop = 0;
	let clock = Date.now();

	try {
		const receipt = await runRestartStack({
			home,
			id: "update-flipped-pin",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					brokerStopped = true;
					brokerRunning = false;
					assertActiveCallsSinceStop = 0;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command[1] === "bootstrap") {
					bootstrapPin = await readlink(currentLink);
					if (bootstrapPin !== newVersion) return 1;

					brokerLease = await acquireLease(home, "broker");
					brokerRunning = true;
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") {
					return brokerRunning ? { pid: process.pid } : undefined;
				}
				return undefined;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms: number) => {
				clock += ms;
			},
			binaryModifiedAt: async () => clock - 10_000,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			prepareRestartDrain: async () => {
				const drainController = new AbortController();
				const obj = {
					superseded: drainController.signal,
					assertActive: async () => {
						if (brokerStopped) {
							assertActiveCallsSinceStop++;
							if (assertActiveCallsSinceStop === 1) {
								throw new Error("persona turn delivery was not confirmed before the restart drain deadline");
							}
						}
					},
					cancel: async () => {},
					close: async () => {},
				};
				return obj;
			},
		});

		// Verify that broker stop succeeded
		const stopCommand = commands.find((cmd) => cmd[1] === "bootout");
		expect(stopCommand).toBeDefined();

		// Verify that bootstrap was called (recovery attempted)
		const bootstrapCommand = commands.find((cmd) => cmd[1] === "bootstrap");
		expect(bootstrapCommand).toBeDefined();

		expect(bootstrapPin).toBe(newVersion);
		expect(await readlink(currentLink)).toBe(newVersion);
		expect(receipt.state).toBe("failed");

		// Verify broker recovery was successful
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.brokerRecoveryState).toBe("recovered");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("broker restore command failure records recovery_required state", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const version = "0.19.0";

	const versionDir = join(gjcPrefix, version, "bin");
	await mkdir(versionDir, { recursive: true });
	await writeFile(join(versionDir, "gjc"), `gjc ${version}`);

	const currentLink = join(gjcPrefix, "current");
	await symlink(version, currentLink, "dir");

	// Create the binary and provision manifest
	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");
	await mkdir(join(home, "broker", "provision"), { recursive: true });
	await writeFile(join(home, "broker", "provision", "manifest.json"), "{}");

	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	const commands: string[][] = [];
	let brokerStopped = false;
	let brokerRunning = true;
	let assertActiveCallsSinceStop = 0;
	let clock = Date.now();

	try {
		const receipt = await runRestartStack({
			home,
			id: "update-restore-fails",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					brokerStopped = true;
					brokerRunning = false;
					assertActiveCallsSinceStop = 0;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command[1] === "bootstrap") {
					// Restore fails (return non-zero)
					return 127;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") {
					return brokerRunning ? { pid: process.pid } : undefined;
				}
				return undefined;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms: number) => {
				clock += ms;
			},
			binaryModifiedAt: async () => clock - 10_000,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			prepareRestartDrain: async () => {
				const drainController = new AbortController();
				const obj = {
					superseded: drainController.signal,
					assertActive: async () => {
						if (brokerStopped) {
							assertActiveCallsSinceStop++;
							if (assertActiveCallsSinceStop === 1) {
								throw new Error("persona turn delivery was not confirmed before the restart drain deadline");
							}
						}
					},
					cancel: async () => {},
					close: async () => {},
				};
				return obj;
			},
		});

		// Verify that broker stop succeeded
		const stopCommand = commands.find((cmd) => cmd[1] === "bootout");
		expect(stopCommand).toBeDefined();

		// Verify that bootstrap was attempted
		const bootstrapCommand = commands.find((cmd) => cmd[1] === "bootstrap");
		expect(bootstrapCommand).toBeDefined();

		// Verify receipt shows recovery_required state
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toContain("broker restore failed");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("broker restore succeeds but verification fails records recovery_required state", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const version = "0.19.0";

	const versionDir = join(gjcPrefix, version, "bin");
	await mkdir(versionDir, { recursive: true });
	await writeFile(join(versionDir, "gjc"), `gjc ${version}`);

	const currentLink = join(gjcPrefix, "current");
	await symlink(version, currentLink, "dir");

	// Create the binary and provision manifest
	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");
	await mkdir(join(home, "broker", "provision"), { recursive: true });
	await writeFile(join(home, "broker", "provision", "manifest.json"), "{}");

	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	const commands: string[][] = [];
	let brokerStopped = false;
	let brokerRunning = false; // Start stopped
	let assertActiveCallsSinceStop = 0;
	let brokerPidAfterRestore: number | undefined;
	let clock = Date.now();

	try {
		const receipt = await runRestartStack({
			home,
			id: "update-verify-fails",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					brokerStopped = true;
					brokerRunning = false;
					assertActiveCallsSinceStop = 0;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command[1] === "bootstrap") {
					// Restore succeeds but broker won't come up verified
					// Return a different PID than current process so verification fails on PID mismatch
					brokerPidAfterRestore = 99999; // Different PID than process.pid
					brokerRunning = true;
					// Don't re-acquire the lease so verification fails
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") {
					if (!brokerRunning) return undefined;
					// Return the PID set during restore (which won't match the lease owner)
					return { pid: brokerPidAfterRestore ?? process.pid };
				}
				return undefined;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms: number) => {
				clock += ms;
			},
			binaryModifiedAt: async () => clock - 10_000,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			prepareRestartDrain: async () => {
				const drainController = new AbortController();
				const obj = {
					superseded: drainController.signal,
					assertActive: async () => {
						if (brokerStopped) {
							assertActiveCallsSinceStop++;
							if (assertActiveCallsSinceStop === 1) {
								throw new Error("persona turn delivery was not confirmed before the restart drain deadline");
							}
						}
					},
					cancel: async () => {},
					close: async () => {},
				};
				return obj;
			},
		});

		// Verify that broker stop succeeded
		const stopCommand = commands.find((cmd) => cmd[1] === "bootout");
		expect(stopCommand).toBeDefined();

		// Verify that bootstrap was attempted
		const bootstrapCommand = commands.find((cmd) => cmd[1] === "bootstrap");
		expect(bootstrapCommand).toBeDefined();

		// Verify receipt shows recovery_required state (verify failed)
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.brokerRecoveryState).toBe("recovery_required");
		expect(brokerStep?.brokerRecoveryReason).toContain("broker restore verification failed");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("non-zero provision exit after successful stop does not attempt drain-path recovery", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const version = "0.19.0";

	const versionDir = join(gjcPrefix, version, "bin");
	await mkdir(versionDir, { recursive: true });
	await writeFile(join(versionDir, "gjc"), `gjc ${version}`);

	const currentLink = join(gjcPrefix, "current");
	await symlink(version, currentLink, "dir");

	// Create the binary and provision manifest
	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");
	await mkdir(join(home, "broker", "provision"), { recursive: true });
	await writeFile(join(home, "broker", "provision", "manifest.json"), "{}");

	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	const commands: string[][] = [];
	let brokerStopped = false;
	let brokerRunning = true;
	let provisionCalled = false;
	let clock = Date.now();

	try {
		const receipt = await runRestartStack({
			home,
			id: "update-provision-nonzero",
			trigger: "update",
			platform: "darwin",
			uid: 501,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			launchAgentsDir: join(home, "agents"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "bootout") {
					brokerStopped = true;
					brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) {
					provisionCalled = true;
					// Throw an error during provision (simulating a spawn/command failure)
					throw new Error("provision command failed: subprocess error");
				}
				if (command[1] === "bootstrap") {
					// Should not be called if provision fails
					brokerRunning = true;
					await brokerLease?.release();
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") {
					return brokerRunning ? { pid: process.pid } : undefined;
				}
				return undefined;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms: number) => {
				clock += ms;
			},
			binaryModifiedAt: async () => clock - 10_000,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			prepareRestartDrain: async () => {
				const drainController = new AbortController();
				const obj = {
					superseded: drainController.signal,
					assertActive: async () => {
						// Should not throw since provision fails before drain is checked
					},
					cancel: async () => {},
					close: async () => {},
				};
				return obj;
			},
		});

		// Verify that broker stop succeeded
		const stopCommand = commands.find((cmd) => cmd[1] === "bootout");
		expect(stopCommand).toBeDefined();

		// Verify that provision was attempted
		expect(provisionCalled).toBe(true);

		// Verify that bootstrap was NOT attempted (provision failed)
		const bootstrapCommand = commands.find((cmd) => cmd[1] === "bootstrap");
		expect(bootstrapCommand).toBeUndefined();

		// Verify receipt shows not_attempted state (failure was not drain-related)
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.brokerRecoveryState).toBe("not_attempted");
		expect(brokerStep?.brokerRecoveryReason).toBe("failure was not a drain-rejection error");
		// Verify that the step detail contains the provision error
		expect(brokerStep?.detail).toContain("provision command failed");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("provision spawn error after successful stop does not attempt drain-path recovery", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const version = "0.19.0";

	const versionDir = join(gjcPrefix, version, "bin");
	await mkdir(versionDir, { recursive: true });
	await writeFile(join(versionDir, "gjc"), `gjc ${version}`);

	const currentLink = join(gjcPrefix, "current");
	await symlink(version, currentLink, "dir");

	// Create the binary and provision manifest
	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");
	await mkdir(join(home, "broker", "provision"), { recursive: true });
	await writeFile(join(home, "broker", "provision", "manifest.json"), "{}");

	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	const commands: string[][] = [];
	let brokerStopped = false;
	let brokerRunning = true;
	let provisionCalled = false;
	let clock = Date.now();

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
				commands.push([...command]);
				if (command[1] === "bootout") {
					brokerStopped = true;
					brokerRunning = false;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command.includes("provision")) {
					provisionCalled = true;
					// Throw a spawn/execution error during provision
					throw new Error("command failed: ENOENT - cannot spawn process");
				}
				if (command[1] === "bootstrap") {
					// Should not be called if provision fails
					brokerRunning = true;
					await brokerLease?.release();
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") {
					return brokerRunning ? { pid: process.pid } : undefined;
				}
				return undefined;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms: number) => {
				clock += ms;
			},
			binaryModifiedAt: async () => clock - 10_000,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			prepareRestartDrain: async () => {
				const drainController = new AbortController();
				const obj = {
					superseded: drainController.signal,
					assertActive: async () => {
						// Should not throw since provision fails before drain is checked
					},
					cancel: async () => {},
					close: async () => {},
				};
				return obj;
			},
		});

		// Verify that broker stop succeeded
		const stopCommand = commands.find((cmd) => cmd[1] === "bootout");
		expect(stopCommand).toBeDefined();

		// Verify that provision was attempted
		expect(provisionCalled).toBe(true);

		// Verify that bootstrap was NOT attempted (provision failed)
		const bootstrapCommand = commands.find((cmd) => cmd[1] === "bootstrap");
		expect(bootstrapCommand).toBeUndefined();

		// Verify receipt shows not_attempted state (failure was not drain-related)
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(brokerStep?.brokerRecoveryState).toBe("not_attempted");
		expect(brokerStep?.brokerRecoveryReason).toBe("failure was not a drain-rejection error");
		// Verify that the step detail contains the spawn error
		expect(brokerStep?.detail).toContain("ENOENT");
	} finally {
		await brokerLease?.release();
		await cleanup();
	}
});

test("broker restart on linux systemd with drain failure after stop", async () => {
	const { home, cleanup } = await tempHome();
	const binDir = join(home, "bin");
	await mkdir(binDir);

	// Set up gjc symlinks and versions
	const gjcPrefix = join(home, "gjc");
	await mkdir(gjcPrefix);
	const version = "0.19.0";

	const versionDir = join(gjcPrefix, version, "bin");
	await mkdir(versionDir, { recursive: true });
	await writeFile(join(versionDir, "gjc"), `gjc ${version}`);

	const currentLink = join(gjcPrefix, "current");
	await symlink(version, currentLink, "dir");

	// Create the binary and provision manifest
	await writeFile(join(binDir, "gajaeway-gateway"), "#!/bin/sh\necho binary");
	await mkdir(join(home, "broker", "provision"), { recursive: true });
	await writeFile(join(home, "broker", "provision", "manifest.json"), "{}");

	let brokerLease: Lease | undefined = await acquireLease(home, "broker");
	const commands: string[][] = [];
	let brokerStopped = false;
	let brokerRunning = true;
	let assertActiveCallsSinceStop = 0;
	let clock = Date.now();

	try {
		const receipt = await runRestartStack({
			home,
			id: "update-linux-drain",
			trigger: "update",
			platform: "linux",
			uid: 1000,
			binDir: BIN_DIR,
			env: { ...process.env, HOME: home },
			unitDir: join(home, "systemd", "user"),
			runner: async (command) => {
				commands.push([...command]);
				if (command[1] === "stop" || command.includes("stop")) {
					brokerStopped = true;
					brokerRunning = false;
					assertActiveCallsSinceStop = 0;
					await brokerLease?.release();
					brokerLease = undefined;
					return 0;
				}
				if (command[1] === "start" || command.includes("start")) {
					brokerLease = await acquireLease(home, "broker");
					brokerRunning = true;
					return 0;
				}
				return 0;
			},
			probe: async (label) => {
				if (label === "dev.gajaeway.broker") {
					return brokerRunning ? { pid: process.pid } : undefined;
				}
				return undefined;
			},
			isServiceInstalled: async (label) => label === "dev.gajaeway.broker",
			now: () => clock,
			monotonicNow: () => clock,
			sleep: async (ms: number) => {
				clock += ms;
			},
			binaryModifiedAt: async () => clock - 10_000,
			verifyTimeoutMs: 5_000,
			pollMs: 1_000,
			prepareRestartDrain: async () => {
				const drainController = new AbortController();
				const obj = {
					superseded: drainController.signal,
					assertActive: async () => {
						if (brokerStopped) {
							assertActiveCallsSinceStop++;
							if (assertActiveCallsSinceStop === 1) {
								throw new Error("persona turn delivery was not confirmed before the restart drain deadline");
							}
						}
					},
					cancel: async () => {},
					close: async () => {},
				};
				return obj;
			},
		});

		// Verify that broker stop succeeded
		const stopCommand = commands.find((cmd) => cmd.includes("stop") || cmd[1] === "stop");
		expect(stopCommand).toBeDefined();

		// Verify that start was called (recovery attempted)
		const startCommand = commands.find((cmd) => cmd.includes("start") || cmd[1] === "start");
		expect(startCommand).toBeDefined();

		// Verify receipt shows successful recovery
		const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
		expect(receipt.state).toBe("failed"); // Step failed initially but recovered
		expect(brokerStep?.brokerRecoveryState).toBe("recovered");
		expect(brokerStep?.detail).toContain("recovered and verified");
	} finally {
		await brokerLease?.release();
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

test("recovered-broker continuation probes cycle gates and keeps the receipt failed with the gate diagnostic", async () => {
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
		expect(brokerStep?.brokerRecoveryState).toBe("recovered");
		expect(brokerStep?.detail).toContain("broker recovered and verified");
	} finally {
		await fixture.releaseLeases();
		await fixture.cleanup();
	}
});
