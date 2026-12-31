import { runUp } from "../../src/up";

const home = process.argv[2];
const binDir = process.argv[3];
const mode = process.argv[4] ?? "before-registration";
if (!home || !binDir) throw new Error("usage: up-interrupt-fixture.ts HOME BINDIR [MODE]");

if (mode === "before-registration") {
	// Blocks between spawning the detached broker and persisting its PID record so the
	// test can deliver SIGINT while the child is not yet durably tracked.
	await runUp(["--bin-dir", binDir], {
		home,
		skipSetup: true,
		skipSpawn: true,
		brokerSettleMs: 0,
		pollIntervalMs: 1,
		log: () => {},
		probeGateway: async () => false,
		readProcessStartIdentity: () => new Promise<string | undefined>(() => {}),
		openProcessOwnershipHandle: () => ({ signal: () => true, close: () => {} }),
	});
} else {
	// Leaves the detached stack tracked and blocks in readiness polling so the test can
	// deliver SIGINT after successful registration.
	await runUp(["--bin-dir", binDir], {
		home,
		skipSetup: true,
		skipSpawn: true,
		brokerSettleMs: 0,
		pollIntervalMs: 20,
		timeoutMs: 60_000,
		log: () => {},
		probeGateway: async () => ({ live: false, ready: false }),
		openProcessOwnershipHandle: () => ({ signal: () => true, close: () => {} }),
	});
}
