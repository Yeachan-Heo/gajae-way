import { expect, spyOn, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease, LeaseHeldError, leaseHeld } from "@gajae-gateway/home";
import { ImageOutbox } from "../src/image-outbox";
import { ReconnectingGateway, runDiscordAdapterWithLease, startDiscordAdapter } from "../src/main";

async function withHome(body: (home: string) => Promise<void>): Promise<void> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-lease-"));
	try {
		await body(home);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}

async function runAdapter(home: string): Promise<{ code: number; stderr: string }> {
	const child = Bun.spawn(["bun", join(import.meta.dir, "../src/main.ts")], {
		stdout: "pipe",
		stderr: "pipe",
		env: { ...process.env, GAJAEWAY_HOME: home },
	});
	const [stderr, code] = await Promise.all([new Response(child.stderr).text(), child.exited]);
	return { code, stderr };
}

test("a second Discord adapter process exits 1 with lease_held", async () => {
	await withHome(async (home) => {
		const lease = await acquireLease(home, "adapter-discord");
		try {
			const result = await runAdapter(home);
			expect(result.code).toBe(1);
			expect(result.stderr).toContain("lease_held name=adapter-discord");
			expect(result.stderr).toContain(`owner_pid=${process.pid}`);
		} finally {
			await lease.release();
		}
	});
}, 30_000);

test("the Discord adapter lease is released when its startup lifetime ends", async () => {
	await withHome(async (home) => {
		let heldDuringRun = false;
		await runDiscordAdapterWithLease(home, async () => {
			heldDuringRun = await leaseHeld(home, "adapter-discord");
		});
		expect(heldDuringRun).toBe(true);
		expect(await leaseHeld(home, "adapter-discord")).toBe(false);
		const next = await acquireLease(home, "adapter-discord");
		await next.release();
	});
});

test("in-process startDiscordAdapter enforces the adapter lease", async () => {
	await withHome(async (home) => {
		const oldHome = process.env.GAJAEWAY_HOME;
		process.env.GAJAEWAY_HOME = home;
		const lease = await acquireLease(home, "adapter-discord");
		try {
			await expect(
				startDiscordAdapter({
					tokenFile: join(home, "unused-token"),
					token: "unused-token",
					configPath: join(home, "adapter-discord.json"),
				}),
			).rejects.toBeInstanceOf(LeaseHeldError);
		} finally {
			await lease.release();
			if (oldHome === undefined) delete process.env.GAJAEWAY_HOME;
			else process.env.GAJAEWAY_HOME = oldHome;
		}
	});
});

test("adapter close drains active outbox work before releasing its owned lease", async () => {
	await withHome(async (home) => {
		const lease = await acquireLease(home, "adapter-discord");
		const outbox = new ImageOutbox(join(home, "image-outbox.json"));
		let flushStartedResolve!: () => void;
		const flushStarted = new Promise<void>((resolve) => {
			flushStartedResolve = resolve;
		});
		let releaseFlushResolve!: () => void;
		const flushGate = new Promise<void>((resolve) => {
			releaseFlushResolve = resolve;
		});
		const flushSpy = spyOn(outbox, "flush").mockImplementation(async () => {
			flushStartedResolve();
			await flushGate;
		});
		let gateway: ReconnectingGateway | undefined;
		try {
			gateway = new ReconnectingGateway(
				"unused-socket",
				{ channels: { fetch: async () => ({}) } } as never,
				{ token: "unused", tokenFile: "unused", configPath: "unused", channels: {} } as never,
				undefined,
				undefined,
				join(home, "recovery-cursor.json"),
				() => undefined,
				undefined,
				async () => {},
				undefined,
				undefined,
				undefined,
				outbox,
			);
			gateway.adoptOwnedLease(lease);
			const closing = gateway.close();
			await flushStarted;
			expect(await leaseHeld(home, "adapter-discord")).toBe(true);
			releaseFlushResolve();
			await closing;
			expect(await leaseHeld(home, "adapter-discord")).toBe(false);
		} finally {
			releaseFlushResolve();
			gateway?.dispose();
			flushSpy.mockRestore();
			await lease.release();
		}
	});
});
