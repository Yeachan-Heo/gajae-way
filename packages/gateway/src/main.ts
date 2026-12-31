import { join } from "node:path";
import { exitOnLeaseHeld, installUpStopEndpoint, LeaseError, LeaseHeldError } from "@gajae-gateway/home";
import { installStructuredLogging } from "@gajae-gateway/log";
import { GATEWAY_STARTING_GRACE_MS } from "@gajae-gateway/protocol";
import { type BootedGateway, bootGateway } from "./boot";
import { runBrokerAgentCommand } from "./broker-agent/command";
import { runBrokerHost } from "./broker-host";
import { gatewayHome, loadConfig } from "./config";
import { checkConfigFile, configCheckExitCode, defaultConfigPath, renderConfigCheck } from "./config-check";
import { DEFAULT_EXIT_WRITER, installExitReporter } from "./exit-report";
import { SecretGuard, secretSourcesFromEnv } from "./guard/secret-guard";
import { installLivenessWatchdog, installStartupWatchdog } from "./liveness-watchdog";
import { assertNoRestoreJournal } from "./offline";
import { runCensus } from "./ops/census";
import { runCutover } from "./ops/cutover";
import { runMigrate } from "./ops/migrate";
import { runRestore } from "./ops/restore";
import { sanitizeDiagnostic } from "./orchestrator/rebind";
import { gatewayPendingExitMarkerPath, recordGatewayStop } from "./restart-history";

/**
 * Hard ceiling on an ordered stop. Below the 40s gateway `TimeoutStopSec` the service
 * files ship with, so a stop that cannot settle still exits under its own
 * name instead of being SIGKILLed with nothing in the journal (#225).
 */
const SHUTDOWN_DEADLINE_MS = 35_000;

const [command, ...args] = process.argv.slice(2);
if (command === "config" && args[0] === "check") {
	// Validation runs without booting anything: this is the pre-restart gate for
	// a host where an invalid config means launchd respawns a process that exits 1.
	const result = await checkConfigFile(args[1] ?? defaultConfigPath());
	for (const line of renderConfigCheck(result)) console.log(line);
	process.exitCode = configCheckExitCode(result);
} else if (command === "redact") {
	// The daemon's outbound redaction as a filter, for tools that post to chat
	// without the gateway (a bot-token Slack API wrapper): stdin -> stdout.
	const guard = new SecretGuard(secretSourcesFromEnv(process.env, undefined, gatewayHome()), { log: () => {} });
	process.stdout.write(guard.redact(await Bun.stdin.text()).text);
} else if (command === "broker") {
	if (args.length > 0) {
		console.error("usage: gajaeway-gateway broker");
		process.exitCode = 2;
	} else {
		try {
			process.exitCode = await runBrokerHost(await loadConfig());
		} catch (error) {
			console.error(
				error instanceof LeaseHeldError
					? error.message
					: sanitizeDiagnostic(error instanceof Error ? error.message : String(error)),
			);
			process.exitCode = 1;
		}
	}
} else if (command === "broker-agent") {
	try {
		const config = await loadConfig();
		await assertNoRestoreJournal(config.home);
		process.exitCode = await runBrokerAgentCommand(args, config);
	} catch (error) {
		console.error(
			error instanceof LeaseHeldError
				? error.message
				: sanitizeDiagnostic(error instanceof Error ? error.message : String(error)),
		);
		process.exitCode = 1;
	}
} else if (command === "cutover") {
	if (args.length !== 2 || args[0] !== "--agent-dir") {
		console.error("usage: gajaeway-gateway cutover --agent-dir <dir>");
		process.exitCode = 2;
	} else {
		try {
			process.exitCode = await runCutover({ config: await loadConfig(), agentDir: args[1] as string });
		} catch (error) {
			console.error(
				error instanceof LeaseHeldError
					? error.message
					: sanitizeDiagnostic(error instanceof Error ? error.message : String(error)),
			);
			process.exitCode = 1;
		}
	}
} else if (command === "census") {
	if (args.length !== 0) {
		console.error("usage: gajaeway-gateway census");
		process.exitCode = 2;
	} else {
		try {
			await runCensus(await loadConfig());
			process.exitCode = 0;
		} catch (error) {
			console.error(
				error instanceof LeaseHeldError
					? error.message
					: sanitizeDiagnostic(error instanceof Error ? error.message : String(error)),
			);
			process.exitCode = 1;
		}
	}
} else if (command === "migrate") {
	if (args.length !== 0) {
		console.error("usage: gajaeway-gateway migrate");
		process.exitCode = 2;
	} else {
		try {
			process.exitCode = await runMigrate(await loadConfig());
		} catch (error) {
			console.error(
				error instanceof LeaseHeldError
					? error.message
					: sanitizeDiagnostic(error instanceof Error ? error.message : String(error)),
			);
			process.exitCode = 1;
		}
	}
} else if (command === "restore") {
	const abort = args.includes("--abort");
	const backup = args.filter((arg) => arg !== "--abort");
	if (backup.length > 1 || args.filter((arg) => arg === "--abort").length > 1) {
		console.error("usage: gajaeway-gateway restore <backup> [--abort]");
		process.exitCode = 2;
	} else {
		process.exitCode = await runRestore(backup[0], { home: gatewayHome(), abort });
	}
} else if (command === "daemon") {
	let booted: BootedGateway | undefined;
	const stdio = args.includes("--stdio");
	const disposeLogging = installStructuredLogging({
		path: join(gatewayHome(), "gateway.log"),
		stdio,
		// A heartbeat that ticks while every request fails must say so (#246).
		heartbeatDetails: () => booted?.broker.outage() ?? "",
	});
	// A refused config must exit with the reason, not an unhandled rejection
	// stack: under a launchd KeepAlive an unreadable config would otherwise be a
	// silent crash-loop.
	// The reporter is installed before the boot await, not after it: the death
	// this line has to explain is the one that happens while booting, and a crash
	// during boot never reaches a later installer. Each exit path below reports
	// exactly one cause, written synchronously so the last line survives the
	// process (#182).
	const reporter = installExitReporter({
		onReport: (cause, detail) => {
			// Ordered stops (signal, broker outage, /restart, shutdown) are recorded by
			// boot's close path with the final stop reason. Crashes and unexplained exits
			// never reach it, so persist their class here for restart history (#998).
			if (
				cause !== "uncaught_exception" &&
				cause !== "unhandled_rejection" &&
				cause !== "unexpected_exit" &&
				cause !== "event_loop_stalled" &&
				cause !== "boot_failure"
			)
				return;
			const raw = typeof detail === "string" ? detail : detail instanceof Error ? detail.message : null;
			// Match the exit-report path: never persist a raw fatal message that may carry a credential.
			const stopReason = raw === null ? null : sanitizeDiagnostic(raw) || null;
			recordGatewayStop(gatewayHome(), { pid: process.pid, exitCause: cause, stopReason });
		},
	});
	// A live broker this process cannot reach is a gateway-side fault that only a
	// restart has ever cleared (#246): exit non-zero and let the service manager
	// bring up a fresh process instead of claiming health while serving nothing.
	let exiting = false;
	const onLiveOutageExceeded = (detail: string) => {
		if (exiting) return;
		exiting = true;
		reporter.report("broker_unreachable", detail, 1);
		const exit = () => {
			disposeLogging();
			process.exit(1);
		};
		if (!booted) return exit();
		// An ordered stop that wedges must not keep the dead gateway resident.
		setTimeout(exit, SHUTDOWN_DEADLINE_MS);
		void booted.stop("broker unreachable").then(exit, exit);
	};
	let cancelStartupWatchdog: (() => void) | undefined;
	let requestDaemonStop: (() => void) | undefined;
	try {
		await installUpStopEndpoint({
			onStop: () => {
				// Before boot completes there is no server to drain; exit directly so the
				// ownership stop request is still honored.
				if (requestDaemonStop === undefined) process.exit(0);
				requestDaemonStop();
			},
		});
		// A boot that never reaches the listener still holds the lease; bound it end to end
		// so the process exits for the supervisor instead of looking healthy as `starting` forever.
		cancelStartupWatchdog = installStartupWatchdog({
			onTimeout: () => {
				reporter.report(
					"boot_failure",
					`gateway startup exceeded ${GATEWAY_STARTING_GRACE_MS}ms; exiting for supervisor restart`,
					1,
				);
				disposeLogging();
				process.exit(1);
			},
			exitMarkerPath: gatewayPendingExitMarkerPath(gatewayHome()),
		});
		const server = await bootGateway({
			stdio,
			broker: { onLiveOutageExceeded },
		});
		cancelStartupWatchdog();
		cancelStartupWatchdog = undefined;
		booted = server;
		// A wedged main thread never exits on its own, so Restart=always never fires (#615).
		installLivenessWatchdog({ exitMarkerPath: gatewayPendingExitMarkerPath(gatewayHome()) });
		let shutdownStarted = false;
		const shutdown = (signal: NodeJS.Signals) => {
			if (shutdownStarted) return;
			shutdownStarted = true;
			reporter.report("signal", signal, 0);
			// The stop is bounded and the exit explicit (#225): relays, session hosts
			// and the broker child keep the event loop alive, so a stop that merely
			// returned burned the unit's TimeoutStopSec and was SIGKILLed every time.
			const watchdog = setTimeout(() => {
				// Synchronous like the exit report: an async stderr write is dropped by
				// the exit that follows it (#182).
				DEFAULT_EXIT_WRITER(`gateway_shutdown_timeout signal=${signal} deadlineMs=${SHUTDOWN_DEADLINE_MS}\n`);
				disposeLogging();
				process.exit(1);
			}, SHUTDOWN_DEADLINE_MS);
			watchdog.unref();
			void server
				.stop("signal received")
				.catch((error: unknown) =>
					console.error(
						`gateway shutdown failed: ${sanitizeDiagnostic(error instanceof Error ? error.message : String(error))}`,
					),
				)
				.finally(() => {
					clearTimeout(watchdog);
					disposeLogging();
					process.exit(0);
				});
		};
		requestDaemonStop = () => shutdown("SIGTERM");
		process.once("SIGINT", () => shutdown("SIGINT"));
		process.once("SIGTERM", () => shutdown("SIGTERM"));
	} catch (error) {
		cancelStartupWatchdog?.();
		cancelStartupWatchdog = undefined;
		if (error instanceof LeaseHeldError) exitOnLeaseHeld(error);
		const detail =
			error instanceof LeaseError
				? error.message
				: sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || "unknown_error";
		reporter.report("boot_failure", detail, 1);
		disposeLogging();
		process.exit(1);
	}
} else {
	console.error(
		"usage: gajaeway-gateway daemon [--stdio] | broker | broker-agent ... | cutover --agent-dir <dir> | census | migrate | restore <backup> [--abort] | config check [path] | redact < text",
	);
	process.exitCode = 2;
}
