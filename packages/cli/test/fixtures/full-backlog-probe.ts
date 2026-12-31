import { writeFile } from "node:fs/promises";
import { probeUnixSocketConnect } from "@gajae-gateway/home";
import { probeGatewayStatus } from "../../src/gateway-status";

const [socketPath, home, timeoutArg, resultPath] = process.argv.slice(2);
if (!socketPath || !home || !timeoutArg || !resultPath) {
	throw new Error("usage: full-backlog-probe <socket-path> <home> <timeout-ms> <result-path>");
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

await writeFile(resultPath, JSON.stringify({ native, nativeMs, probe, probeMs }));
