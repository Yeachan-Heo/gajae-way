import { writeFile } from "node:fs/promises";
import { probeUnixSocketConnect } from "@gajae-gateway/home";
import { probeGatewayStatus } from "../../src/gateway-status";
import { runHealthcheck } from "../../src/healthcheck";

const [socketPath, home, timeoutArg, resultPath, statePath] = process.argv.slice(2);
if (!socketPath || !home || !timeoutArg || !resultPath) {
	throw new Error("usage: full-backlog-probe <socket-path> <home> <timeout-ms> <result-path> [state-path]");
}
const timeoutMs = Number(timeoutArg);
if (!Number.isFinite(timeoutMs)) throw new Error("timeout-ms must be numeric");

const nativeStarted = performance.now();
const native = probeUnixSocketConnect(socketPath);
const nativeMs = performance.now() - nativeStarted;
process.stdout.write("native-returned\n");

const probeStarted = performance.now();
const probe = await probeGatewayStatus(socketPath, home, timeoutMs);
const probeMs = performance.now() - probeStarted;
process.stdout.write("probe-returned\n");

let healthcheck: { decisionAction: string; restarts: number } | null = null;
if (statePath) {
	let restarts = 0;
	const result = await runHealthcheck({
		statePath,
		probe: async () => {
			const outcome = await probeGatewayStatus(socketPath, home, timeoutMs);
			if (outcome.outcome === "healthy") return { outcome: "healthy" as const };
			if (outcome.outcome === "inconclusive")
				return { outcome: "inconclusive" as const, reason: outcome.error ?? "permission denied" };
			return { outcome: "failed" as const };
		},
		restart: () => {
			restarts++;
		},
		timeoutMs,
		log: () => {},
	});
	healthcheck = { decisionAction: result.decision.action, restarts };
}
await writeFile(resultPath, JSON.stringify({ native, nativeMs, probe, probeMs, healthcheck }));
