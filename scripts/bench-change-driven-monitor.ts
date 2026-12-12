import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { startWebhook } from "../packages/gateway/src/monitors/triggers/webhook";
import { ChangeDrivenMonitor, type ChangeObservation, submitWebhook } from "./change-driven-monitor";

// Synthetic author only: no model/provider credentials or billed usage. HTTP ingress and disk ledger are real.
const iterations = 100;
const directory = mkdtempSync(join(tmpdir(), "change-monitor-bench-"));
try {
	for (const changed of [false, true]) {
		for (const gated of [false, true]) {
			let authorStarts = 0;
			const db = new Database(join(directory, `${changed}-${gated}.sqlite`));
			const producer = new ChangeDrivenMonitor(db);
			const server = startWebhook({
				port: 0,
				monitors: () => [
					{
						monitorId: "bench",
						route: "bench",
						eventType: "bench.changed",
						auth: { kind: "bearer", secret: "synthetic-benchmark-only" },
					},
				],
				submit: () => {
					authorStarts++;
					// Fixed stand-in author CPU; not representative of provider latency/tokenization.
					for (let n = 0; n < 100; n++) createHash("sha256").update("synthetic-context".repeat(1000)).digest();
					return `event-${authorStarts}`;
				},
			});
			const send = (payload: unknown) =>
				submitWebhook(`http://127.0.0.1:${server.port}/hook/bench`, "synthetic-benchmark-only", payload);
			const proof = (revision: string): ChangeObservation => ({
				kind: "complete",
				revision,
				proofRef: `synthetic:${revision}`,
				coverage: "all-inputs",
				pendingDecision: false,
				dueFollowUp: false,
				timeDependent: false,
				coverageGap: false,
			});
			const seed = await producer.run(async () => proof("0"), send);
			if (!seed.id) throw new Error("missing seed receipt");
			producer.confirmProcessed(seed.id, "synthetic-seed");
			authorStarts = 0;
			const before = process.cpuUsage();
			const start = performance.now();
			const latencies: number[] = [];
			for (let i = 0; i < iterations; i++) {
				const tick = performance.now();
				const revision = changed ? String(i + 1) : "0";
				if (gated) {
					const result = await producer.run(async () => proof(revision), send);
					if (result.id) producer.confirmProcessed(result.id, `synthetic-receipt:${i}`);
				} else await send({ revision });
				latencies.push(performance.now() - tick);
			}
			const cpu = process.cpuUsage(before);
			console.log(
				JSON.stringify({
					workload: changed ? "changed" : "unchanged",
					mode: gated ? "producer" : "polling",
					iterations,
					cpuMs: (cpu.user + cpu.system) / 1000,
					elapsedMs: performance.now() - start,
					authorStarts,
					modelCalls: 0,
					inputTokens: null,
					cacheTokens: null,
					meanCheckToSyntheticActionMs: changed ? latencies.reduce((a, b) => a + b, 0) / iterations : null,
				}),
			);
			server.stop(true);
			db.close();
		}
	}
} finally {
	rmSync(directory, { recursive: true, force: true });
}
