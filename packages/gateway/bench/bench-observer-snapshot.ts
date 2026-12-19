/**
 * Run: bun packages/gateway/bench/bench-observer-snapshot.ts [samples=5] [origins=15] [indexRows=500]
 * Isolated synthetic CLI benchmark: no GJC profile, broker, provider or network.
 * Both variants use #812's limiter; "old" disables only the discovery snapshot.
 * CPU/RSS are measured, not extrapolated from a delay. This does NOT measure GJC
 * startup or broker CPU. Each cold child reads the entire generated index.
 */
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { type ObserverSnapshot, parseObserverSnapshot } from "../src/orchestrator/observer-snapshot";
import { PersonaSessionManager } from "../src/orchestrator/persona-session";
import { currentSweep, sweepControl } from "../src/orchestrator/sweep-limiter";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, ScriptedSessionPort } from "../test/session-port.fake";
import { sampleAggregateRssBytes } from "./observer-rss";

const samples = Number(process.argv[2] ?? 5);
const population = Number(process.argv[3] ?? 15);
const indexRows = Number(process.argv[4] ?? 500);
if (
	![samples, population, indexRows].every((value) => Number.isSafeInteger(value) && value > 0) ||
	indexRows < population
)
	throw new Error("positive integer samples/origins/indexRows required; indexRows >= origins");
const child = fileURLToPath(new URL("../test/observer-snapshot-bench-child.ts", import.meta.url));
const round = (n: number) => Math.round(n * 100) / 100;
const aggregateRssSupported = process.platform === "linux";
const p95 = (values: number[]) => [...values].sort((a, b) => a - b)[Math.ceil(values.length * 0.95) - 1] ?? 0;

async function run(variant: "old" | "new", scenario: "idle" | "pending" | "broker-replacement") {
	const home = await mkdtemp(join(tmpdir(), "observer-bench-"));
	const repo = join(home, "workspace");
	const index = join(home, "index.json");
	const db = await Store.open(join(home, "db.sqlite"));
	let generation = 1;
	let measuring = false;
	let sweepChildren = 0;
	let childCpuMs = 0;
	let maxChildRss = 0;
	let peakChildren = 0;
	let sampledPeakRss: number | null = aggregateRssSupported ? 0 : null;
	const pids = new Set<number>();
	let replace = scenario === "broker-replacement";
	const cli = async (command: "list" | "inspect", sessionId = "") => {
		const sweep = currentSweep();
		const execute = async () => {
			const proc = Bun.spawn([process.execPath, child, index, command, sessionId], { stdout: "pipe", stderr: "pipe" });
			pids.add(proc.pid);
			peakChildren = Math.max(peakChildren, pids.size);
			if (sweep) sweepChildren++;
			const stdout = await new Response(proc.stdout).text();
			const exit = await proc.exited;
			pids.delete(proc.pid);
			const usage = proc.resourceUsage();
			if (usage) {
				childCpuMs += Number(usage.cpuTime.total) / 1000;
				maxChildRss = Math.max(maxChildRss, usage.maxRSS);
			}
			if (exit !== 0) throw new Error("synthetic child failed");
			// Same replacement trigger in both variants: the first sweep child ends
			// under a different generation than it began. New must exact-fallback.
			if (sweep && replace) {
				generation++;
				replace = false;
			}
			return stdout;
		};
		return sweep ? sweep.read(execute) : execute();
	};
	class Port extends ScriptedSessionPort {
		observerSnapshot?: () => Promise<ObserverSnapshot | undefined>;
		override async liveness(input: Parameters<ScriptedSessionPort["liveness"]>[0]) {
			if (measuring) await cli("inspect", input.sessionId);
			return super.liveness(input);
		}
		override async inspect(input: Parameters<ScriptedSessionPort["inspect"]>[0]) {
			if (measuring) await cli("inspect", input.sessionId);
			return super.inspect(input);
		}
		override async bind(input: Parameters<ScriptedSessionPort["bind"]>[0]) {
			return sweepControl(async () => {
				// Model an interactive cold boundary without any external lifecycle effect.
				if (measuring) await cli("inspect", "interactive");
				return super.bind(input);
			});
		}
	}
	const port = new Port();
	attachTestBrokerOwnership(db, port, join(home, "agent"));
	const manager = () =>
		new PersonaSessionManager({
			database: db,
			port,
			instanceId: "bench",
			repo,
			maxLiveHosts: population + 10,
			brokerGeneration: () => generation,
			log: () => {},
			onTurnStart: ({ trigger }) => ({ text: trigger.body }),
		});
	let actor = manager();
	const origins = Array.from({ length: population }, (_, i) => ({
		key: `loopback/loopback/bench-${i}`,
		ref: { platform: "loopback", kind: "loopback", conversationId: `bench-${i}` },
	}));
	const enqueue = (origin: (typeof origins)[number], id: string) =>
		db.transaction((tx) =>
			db.inbox.enqueue(tx, {
				messageId: id,
				originKey: origin.key,
				originRefJson: JSON.stringify(origin.ref),
				body: "synthetic pending turn",
				source: "platform",
			}),
		);
	try {
		for (const origin of origins) {
			enqueue(origin, origin.key);
			await actor.notifyInbound(origin.key);
		}
		for (const send of port.sends) port.complete(send.opRef, "done");
		for (const origin of origins) await actor.tick(origin.key);
		for (let n = 0; n < 200 && port.sends.some((send) => db.inbox.turnRow(send.opRef)?.turn_state !== "done"); n++)
			await Bun.sleep(5);
		if (port.sends.some((send) => db.inbox.turnRow(send.opRef)?.turn_state !== "done"))
			throw new Error("fixture failed to settle");
		for (const origin of origins) db.transaction((tx) => db.bindings.touch(tx, origin.key, JSON.stringify(origin.ref)));
		await actor.stop();
		for (const send of port.sends) port.setSessionState(send.sessionId, { live: false });
		const rows = Array.from({ length: indexRows }, (_, i) => ({
			sessionId: port.sends[i]?.sessionId ?? `extra-${i}`,
			live: false,
			deleted: false,
			ambiguous: false,
			hostIncarnation: `incarnation-${i}`,
			endpointGeneration: 1,
			indexSeq: i + 1,
			activity: { state: "idle", at: 1 },
		}));
		await writeFile(index, JSON.stringify(rows));
		actor = manager();
		if (variant === "new") port.observerSnapshot = async () => parseObserverSnapshot(await cli("list"));
		const pending = {
			key: "loopback/loopback/pending",
			ref: { platform: "loopback", kind: "loopback", conversationId: "pending" },
		};
		if (scenario === "pending") enqueue(pending, "pending");
		measuring = true;
		const cpuStart = process.cpuUsage();
		const started = performance.now();
		let discovered: number | null = null;
		let sampling = false;
		const timer = setInterval(() => {
			if (sampling) return;
			if (sampledPeakRss !== null) {
				sampling = true;
				void sampleAggregateRssBytes([process.pid, ...pids])
					.then((rss) => {
						if (rss !== null && sampledPeakRss !== null) sampledPeakRss = Math.max(sampledPeakRss, rss);
					})
					.finally(() => {
						sampling = false;
					});
			}
			if (
				scenario === "pending" &&
				discovered === null &&
				port.sends.some((send) => db.inbox.turnRow(send.opRef)?.origin_key === pending.key)
			)
				discovered = performance.now() - started;
		}, 5);
		const recovering = actor.recover();
		const interactive: number[] = [];
		// Actual inbox admission through the manager; controlled cold bind fixture.
		const interactiveWork = (async () => {
			for (let i = 0; i < 5; i++) {
				await Bun.sleep(5);
				const origin = {
					key: `loopback/loopback/interactive-${i}`,
					ref: { platform: "loopback", kind: "loopback", conversationId: `interactive-${i}` },
				};
				enqueue(origin, origin.key);
				const before = performance.now();
				await actor.notifyInbound(origin.key);
				interactive.push(performance.now() - before);
			}
		})();
		await recovering;
		const sweepMs = performance.now() - started;
		if (scenario === "pending" && discovered === null) {
			if (!port.sends.some((send) => db.inbox.turnRow(send.opRef)?.origin_key === pending.key))
				throw new Error("pending turn was not dispatched");
			discovered = sweepMs;
		}
		await interactiveWork;
		clearInterval(timer);
		while (sampling) await Bun.sleep(1);
		const cpu = process.cpuUsage(cpuStart);
		measuring = false;
		return {
			variant,
			scenario,
			sweepChildren,
			childCpuMs: round(childCpuMs),
			driverCpuMs: round((cpu.user + cpu.system) / 1000),
			brokerCpuMs: null,
			maxChildRssMiB: round(maxChildRss / 1048576),
			sampledDriverAndChildrenPeakRssMiB: sampledPeakRss === null ? null : round(sampledPeakRss / 1048576),
			peakChildren,
			sweepMs: round(sweepMs),
			interactiveSamples: interactive.length,
			interactiveP95Ms: round(p95(interactive)),
			discoveryMs: discovered === null ? null : round(discovered),
		};
	} finally {
		await actor.stop();
		db.close();
		await rm(home, { recursive: true, force: true });
	}
}
const results = [];
for (const scenario of ["idle", "pending", "broker-replacement"] as const)
	for (const variant of ["old", "new"] as const)
		for (let sample = 0; sample < samples; sample++) results.push({ sample, ...(await run(variant, scenario)) });
console.log(
	JSON.stringify(
		{
			kind: "synthetic-cold-cli-not-gjc",
			samplesPerVariantScenario: samples,
			population,
			indexRows,
			rssSamplingMs: aggregateRssSupported ? 5 : null,
			notes: [
				"old and new both use #812 limiter",
				"child CPU includes interactive children; sweepChildren excludes them",
				"broker CPU unavailable: no broker in synthetic fixture",
				"interactive is gateway inbox admission with synthetic cold bind, not provider response",
				"discovery is pending inbox dispatch; idle and replacement have no lost turn",
				"RSS peak is sampled driver plus child RSS, not exact aggregate high-water",
				...(aggregateRssSupported
					? []
					: ["aggregate sampled RSS unavailable on this platform (requires Linux /proc); null"]),
			],
			results,
		},
		null,
		2,
	),
);
