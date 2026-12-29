import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import { GajaewayClient } from "@gajae-gateway/sdk";
import { type AccountRunner, AiAccount } from "./ai-account";
import { effectiveGatewaySocketPath, type GatewayStatusProbeResult, probeGatewayStatus } from "./gateway-status";
import type { GjcInstallRunner } from "./gjc-install";
import { installServiceStack } from "./service-install";
import {
	currentPlatform,
	type InstallServicesOptions,
	launchAgentBootstrapCommand,
	launchAgentPlistPath,
	readServiceEngineConfig,
	type ServicePlatform,
	serviceSpecs,
	systemdUnitDir,
	systemdUnitName,
	systemdUnitPath,
} from "./services";
import {
	type BrokerAgentRunner,
	defaultBrokerAgentRunner,
	enabledAdapters,
	parseSetupArgs,
	type RunSetupOptions,
	runSetup,
	setupBinDir,
} from "./setup";

const READY_TIMEOUT_MS = 120_000;
const READY_POLL_MS = 1_000;
const PROBE_TIMEOUT_MS = 5_000;

export interface UpOptions extends RunSetupOptions {
	/** Setup options; any present reruns setup even when an adapter is already configured. */
	readonly args?: readonly string[];
	readonly platform?: ServicePlatform;
	readonly services?: Pick<
		InstallServicesOptions,
		"launchAgentsDir" | "unitDir" | "loginPathRunner" | "writeFile" | "uid"
	> & { readonly gjcInstallRunner?: GjcInstallRunner };
	/** Runs gateway and service-manager commands; tests replace it. */
	readonly run?: BrokerAgentRunner;
	readonly probe?: (socketPath: string, home: string) => Promise<GatewayStatusProbeResult>;
	readonly sleep?: (ms: number) => Promise<void>;
	readonly readyTimeoutMs?: number;
	/** Starts the persona's first working session; tests replace it. */
	readonly startFirstDay?: (socketPath: string) => Promise<boolean>;
	/** Runs GJC and provisioning commands for the bot's AI account; tests replace it. */
	readonly accountRunner?: AccountRunner;
	/** Finishes onboarding in the browser when nothing is configured and no setup option was given. */
	readonly onboard?: () => Promise<void>;
}

/** The installed services of one home: what is connected, and how to bring it up. */
export interface Stack {
	readonly account: AiAccount;
	readonly binDir: string;
	readonly launchAgentsDir: string;
	readonly platform: ServicePlatform;
	observe(): Promise<{ readonly up: boolean; readonly missing: readonly string[] }>;
	/** Installs and starts the services, and returns once every adapter is connected. */
	start(): Promise<void>;
	waitUntilConnected(): Promise<void>;
	startFirstDay(): Promise<void>;
}

export async function openStack(options: UpOptions): Promise<Stack> {
	const { home } = options;
	const log = options.log ?? ((line: string) => console.log(line));
	const env = options.env ?? process.env;
	const platform = options.platform ?? currentPlatform();
	const run = options.run ?? defaultBrokerAgentRunner;
	const probe = options.probe ?? ((socket, gatewayHome) => probeGatewayStatus(socket, gatewayHome, PROBE_TIMEOUT_MS));
	const sleep = options.sleep ?? ((ms: number) => Bun.sleep(ms));

	const binDir = await setupBinDir(options);
	const userHome = env.HOME || homedir();
	const launchAgentsDir = options.services?.launchAgentsDir ?? join(userHome, "Library", "LaunchAgents");
	const unitDir = options.services?.unitDir ?? systemdUnitDir(env, userHome);
	await assertServicesBelongToHome(platform, home, launchAgentsDir, unitDir);

	const account = new AiAccount({
		home,
		binDir,
		env,
		...(options.services?.gjcInstallRunner === undefined
			? {}
			: { gjcInstallRunner: options.services.gjcInstallRunner }),
		...(options.accountRunner === undefined ? {} : { run: options.accountRunner }),
	});

	const observe = async (): Promise<{ readonly up: boolean; readonly missing: readonly string[] }> => {
		const adapters = await enabledAdapters(home);
		const socket = (await effectiveGatewaySocketPath(home)) ?? homeLayout(home).socket;
		const { status } = await probe(socket, home);
		const connected = new Set(status?.clients?.map((client) => client.name));
		return {
			up: status !== undefined && status.lifecycle === undefined,
			missing: [
				...(status && status.lifecycle === undefined && status.readiness?.ready !== false ? [] : ["gateway"]),
				...adapters.map((adapter) => `adapter-${adapter}`).filter((name) => !connected.has(name)),
			],
		};
	};

	const start = async (): Promise<void> => {
		log("Installing the runtime and services…");
		await installServiceStack({
			...options.services,
			home,
			caller: "up",
			binDir,
			launchAgentsDir,
			unitDir,
			platform,
			env: { ...env, GAJAEWAY_HOME: home },
			configuredAdaptersOnly: true,
			log,
		});

		const gateway = join(binDir, "gajaeway-gateway");
		const checked = async (command: readonly string[]): Promise<void> => {
			const result = await run(command);
			if (result.exitCode !== 0)
				throw new Error(
					`${command.join(" ")} exited with status ${result.exitCode}\n${`${result.stdout}\n${result.stderr}`.trim()}`,
				);
		};
		const engine = await readServiceEngineConfig(home);
		await checked([gateway, "config", "check", join(home, "config.json")]);

		log("Starting services…");
		const adapterIds = (await enabledAdapters(home)).map((adapter) => `adapter-${adapter}`);
		const wanted = [...(engine.skipBrokerUnit ? [] : ["broker"]), "gateway", ...adapterIds];
		const specs = serviceSpecs().filter((spec) => wanted.includes(spec.id));
		if (platform === "linux") {
			await checked(["systemctl", "--user", "daemon-reload"]);
			await checked(["systemctl", "--user", "enable", "--now", ...specs.map(systemdUnitName)]);
		} else {
			const uid = options.services?.uid ?? process.getuid?.() ?? 0;
			for (const spec of specs) {
				const target = `gui/${uid}/${spec.label}`;
				const loaded = (await run(["launchctl", "print", target])).exitCode === 0;
				// kickstart without -k leaves an already running service alone.
				await checked(
					loaded
						? ["launchctl", "kickstart", target]
						: launchAgentBootstrapCommand({ label: spec.label, uid, launchAgentsDir }),
				);
			}
		}

		await waitUntilConnected();
	};

	const waitUntilConnected = async (): Promise<void> => {
		log("Waiting for the gateway and adapters to connect…");
		const deadline = Date.now() + (options.readyTimeoutMs ?? READY_TIMEOUT_MS);
		for (;;) {
			const { missing } = await observe();
			if (missing.length === 0) break;
			if (Date.now() >= deadline)
				throw new Error(
					[
						`services were started but these did not become ready: ${missing.join(", ")}`,
						...missing.map((id) =>
							platform === "darwin"
								? `  log: ${join(home, `${id}.stderr.log`)}`
								: `  log: journalctl --user -u gajaeway-${id}.service`,
						),
						"Fix the cause, then run gajaeway up again.",
					].join("\n"),
				);
			await sleep(READY_POLL_MS);
		}
	};

	const beginFirstDay = async (): Promise<void> => {
		try {
			const socket = (await effectiveGatewaySocketPath(home)) ?? homeLayout(home).socket;
			if (await (options.startFirstDay ?? startFirstDay)(socket))
				log(
					"Your bot is starting its first day: it reads the channels it can see, then introduces itself to you by DM.",
				);
		} catch (error) {
			log(
				`The first session could not be started now (${error instanceof Error ? error.message : String(error)}); it starts by itself within 30 minutes.`,
			);
		}
	};

	return {
		account,
		binDir,
		launchAgentsDir,
		platform,
		observe,
		start,
		waitUntilConnected,
		startFirstDay: beginFirstDay,
	};
}

/** Creates the bot's agent directory and proves its model answers. The agy engine signs in by itself. */
async function requireWorkingAccount(home: string, account: AiAccount, log: (line: string) => void): Promise<void> {
	if ((await readServiceEngineConfig(home)).engine === "agy") return;
	log("Checking that the bot's AI account answers…");
	await account.prepare();
	const check = await account.check();
	if (!check.ok)
		throw new Error(
			`the bot's AI account does not answer: ${check.reason}\nChoose one with: gajaeway login\nClaude and ChatGPT sign-ins are not copied from your own GJC, so the bot needs its own.`,
		);
}

/**
 * `gajaeway up`: from nothing to a connected bot. Without options an unconfigured
 * home is set up in the browser; with setup options everything happens here. It
 * succeeds only once the model answers and every configured adapter is attached
 * to a ready gateway. Rerunning it after a failure continues from what is in place.
 */
export async function runUp(options: UpOptions): Promise<void> {
	const { home } = options;
	const args = options.args ?? [];
	const log = options.log ?? ((line: string) => console.log(line));
	if (parseSetupArgs(args).mode !== "setup")
		throw new Error("up accepts only adapter setup options; run gajaeway setup for --status or --broker-agent");
	const stack = await openStack(options);
	const configured = (await enabledAdapters(home)).length > 0;
	const before = await stack.observe();
	if (args.length > 0 && before.up)
		throw new Error(
			"the gateway is already running; run gajaeway setup with these options, then gajaeway ops restart-stack",
		);
	if (args.length === 0 && !configured && options.onboard) return await options.onboard();
	const setupRan = args.length > 0 || !configured;
	if (setupRan) await runSetup(args, { ...options, log });
	else if (before.missing.length === 0) return await reportReady(home, log);
	await requireWorkingAccount(home, stack.account, log);
	await stack.start();
	await reportReady(home, log);
	if (setupRan) await stack.startFirstDay();
}

/** Fires the seeded `workday` monitor once instead of waiting for its schedule. False when the home has none. */
async function startFirstDay(socketPath: string): Promise<boolean> {
	const client = await GajaewayClient.connectSocket(socketPath);
	try {
		const { monitors } = await client.request<{
			monitors: readonly { readonly monitorId: string; readonly name: string; readonly enabled: boolean }[];
		}>("monitor.list");
		const workday = monitors.find((monitor) => monitor.name === "workday" && monitor.enabled);
		if (!workday) return false;
		await client.request("monitor.test", { monitorId: workday.monitorId });
		return true;
	} finally {
		await client.close();
	}
}

async function reportReady(home: string, log: (line: string) => void): Promise<void> {
	log(`Ready: gateway and ${(await enabledAdapters(home)).join(", ")} connected. Send your bot a DM.`);
}

/** Service labels are per user, so a second home would silently take over the first one's services. */
async function assertServicesBelongToHome(
	platform: ServicePlatform,
	home: string,
	launchAgentsDir: string,
	unitDir: string,
): Promise<void> {
	const spec = serviceSpecs().find((candidate) => candidate.id === "gateway");
	if (!spec) throw new Error("gateway service specification missing");
	const path = platform === "darwin" ? launchAgentPlistPath(spec, launchAgentsDir) : systemdUnitPath(spec, unitDir);
	let definition: string;
	try {
		definition = await readFile(path, "utf8");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return;
		throw error;
	}
	const installed =
		platform === "darwin"
			? definition.match(/<key>GAJAEWAY_HOME<\/key>\s*<string>([^<]*)<\/string>/)?.[1]
			: definition.match(/^Environment="GAJAEWAY_HOME=(.*)"$/m)?.[1];
	if (installed !== home)
		throw new Error(
			`${path} already runs the gateway for ${installed ?? "an unknown home"}, not ${home}; set GAJAEWAY_HOME to that home or remove those services first`,
		);
}
