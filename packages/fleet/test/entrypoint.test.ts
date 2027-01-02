import { afterEach, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0)) await cleanup();
});

/** Runs the real pod supervisor with stubbed services and returns what it started. */
async function startedServices(config: object, provisioned = false): Promise<string[]> {
	const dir = mkdtempSync(join(tmpdir(), "fleet-entrypoint-"));
	const bin = join(dir, "bin");
	const home = join(dir, "home");
	const log = join(dir, "log");
	mkdirSync(bin);
	mkdirSync(join(home, ".gajaeway", "broker", "provision"), { recursive: true });
	writeFileSync(join(home, ".gajaeway", "config.json"), JSON.stringify({ schemaVersion: 1, ...config }));
	if (provisioned) writeFileSync(join(home, ".gajaeway", "broker", "provision", "manifest.json"), "{}");
	// `grep` stands in for the /data mount check, the only thing the script uses it for.
	for (const [name, body] of [
		["grep", "exit 0"],
		["gajaeway", "exit 0"],
		["gajaeway-gateway", `echo "$1" >> "${log}"`],
	] as const) {
		writeFileSync(join(bin, name), `#!/bin/sh\n${body}\n`);
		chmodSync(join(bin, name), 0o755);
	}
	const supervisor = Bun.spawn(["sh", join(import.meta.dir, "..", "entrypoint.sh")], {
		env: { PATH: `${bin}:${process.env.PATH}`, HOME: home },
		stdout: "ignore",
		stderr: "ignore",
	});
	cleanups.push(async () => {
		supervisor.kill("SIGTERM");
		await supervisor.exited;
		rmSync(dir, { recursive: true, force: true });
	});
	const started = () => (existsSync(log) ? readFileSync(log, "utf8").split("\n").filter(Boolean) : []);
	// A second daemon launch proves that every supervisor has evaluated its condition.
	for (let attempt = 0; attempt < 2000; attempt++) {
		if (started().filter((name) => name === "daemon").length >= 2) break;
		await Bun.sleep(10);
	}
	expect(started()).toContain("daemon");
	return [...new Set(started())].sort();
}

test("a pod runs the broker for gjc once provisioned and for an agy server it manages", async () => {
	const agy = { executable: "/usr/bin/agy" };
	const [managed, provisioned, unprovisioned, claude, embedded, external] = await Promise.all([
		startedServices({ engine: "agy", agy }),
		startedServices({ engine: "gjc" }, true),
		startedServices({ engine: "gjc" }),
		startedServices({ engine: "claude" }),
		startedServices({ engine: "agy", agy: { ...agy, serverMode: "embedded" } }),
		startedServices({ engine: "agy", agy: { ...agy, attachExternalServer: true } }),
	]);
	expect({ managed, provisioned, unprovisioned, claude, embedded, external }).toEqual({
		managed: ["broker", "daemon"],
		provisioned: ["broker", "daemon"],
		unprovisioned: ["daemon"],
		claude: ["daemon"],
		embedded: ["daemon"],
		external: ["daemon"],
	});
}, 30_000);
