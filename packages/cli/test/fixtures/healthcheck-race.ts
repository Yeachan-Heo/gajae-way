import { appendFile } from "node:fs/promises";
import { runHealthcheck } from "../../src/healthcheck";

const [statePath, restartLog] = process.argv.slice(2);
if (!statePath || !restartLog) throw new Error("usage: healthcheck-race <state-path> <restart-log>");
await runHealthcheck({
	statePath,
	probe: async () => ({ outcome: "failed" }),
	restart: async () => {
		await appendFile(restartLog, `${process.pid}\n`);
		await Bun.sleep(250);
	},
	timeoutMs: 5_000,
	lockTimeoutMs: 10_000,
	now: () => Date.parse("2026-12-17T00:00:00.000Z"),
	log: () => {},
});
