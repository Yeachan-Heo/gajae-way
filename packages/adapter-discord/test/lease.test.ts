import { expect, spyOn, test } from "bun:test";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquireLease, LeaseHeldError, leaseHeld } from "@gajae-gateway/home";
import { ImageOutbox } from "../src/image-outbox";
import { decideInbound, ReconnectingGateway, runDiscordAdapterWithLease, startDiscordAdapter } from "../src/main";
import { saveRecoveryCursors, snowflakeFromTimestamp } from "../src/recovery";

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

test("a suspended image owner cannot overwrite a successor outbox after close releases the lease", async () => {
	await withHome(async (home) => {
		const lease = await acquireLease(home, "adapter-discord");
		const outboxPath = join(home, "image-outbox.json");
		const outbox = new ImageOutbox(outboxPath);
		const bot = { id: "bot" };
		const id = snowflakeFromTimestamp(Date.now() - 60_000);
		const channelId = "suspended-image-dm";
		const message = {
			id,
			content: "look at this",
			author: { id: "human", username: "human" },
			channel: { id: channelId, isDMBased: () => true },
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
			createdTimestamp: Date.now() - 60_000,
		};
		let preflightEnteredResolve!: () => void;
		const preflightEntered = new Promise<void>((resolve) => {
			preflightEnteredResolve = resolve;
		});
		let releasePreflight!: () => void;
		const preflightGate = new Promise<void>((resolve) => {
			releasePreflight = resolve;
		});
		const client = {
			request: async (verb: string) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb === "chat.preflight") {
					preflightEnteredResolve();
					await preflightGate;
					return { engaged: true };
				}
				return { engaged: false, turnId: null };
			},
		};
		const adapter = new ReconnectingGateway(
			"unused-socket",
			{ channels: { fetch: async () => ({}) } } as never,
			{ token: "unused", tokenFile: "unused", configPath: "unused", channels: {} } as never,
			undefined,
			undefined,
			join(home, "recovery-cursor.json"),
			() => bot,
			client as never,
			async () => {},
			undefined,
			undefined,
			undefined,
			outbox,
		);
		adapter.adoptOwnedLease(lease);
		try {
			const engagement = decideInbound(message as never, bot, {});
			if (!engagement) throw new Error("expected adapter engagement");
			const image = adapter.processImage(message as never, engagement);
			await preflightEntered;
			await adapter.close();
			expect(await leaseHeld(home, "adapter-discord")).toBe(false);

			const successorLease = await acquireLease(home, "adapter-discord");
			const successorOutbox = new ImageOutbox(outboxPath);
			const successorId = snowflakeFromTimestamp(Date.now() - 30_000);
			try {
				await successorOutbox.put({ messageId: successorId, channelId: "successor", preflight: "pending" });
				releasePreflight();
				expect(await image).toBe("unavailable");
				const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{
					messageId: string;
					preflight?: string;
				}>;
				// The resumed old owner must not write its stale snapshot over successor work.
				expect(rows.some((row) => row.messageId === successorId)).toBe(true);
				expect(rows.find((row) => row.messageId === id)?.preflight).toBe("pending");
			} finally {
				releasePreflight();
				await successorLease.release();
			}
		} finally {
			releasePreflight();
			adapter.dispose();
			await lease.release();
		}
	});
}, 15_000);

test("close prevents a suspended owner from persisting stale cursors over a successor", async () => {
	await withHome(async (home) => {
		const lease = await acquireLease(home, "adapter-discord");
		const cursorPath = join(home, "recovery-cursor.json");
		const outboxPath = join(home, "image-outbox.json");
		const outbox = new ImageOutbox(outboxPath);
		const bot = { id: "bot" };
		const id = snowflakeFromTimestamp(Date.now() - 60_000);
		const channelId = "suspended-cursor-dm";
		const message = {
			id,
			content: "look at this",
			author: { id: "human", username: "human" },
			channel: { id: channelId, isDMBased: () => true },
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
			createdTimestamp: Date.now() - 60_000,
		};
		let preflightEnteredResolve!: () => void;
		const preflightEntered = new Promise<void>((resolve) => {
			preflightEnteredResolve = resolve;
		});
		let releasePreflight!: () => void;
		const preflightGate = new Promise<void>((resolve) => {
			releasePreflight = resolve;
		});
		const client = {
			request: async (verb: string) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb === "chat.preflight") {
					preflightEnteredResolve();
					await preflightGate;
					return { engaged: true, duplicate: true };
				}
				return { engaged: false, turnId: null };
			},
		};
		const adapter = new ReconnectingGateway(
			"unused-socket",
			{ channels: { fetch: async () => ({}) } } as never,
			{ token: "unused", tokenFile: "unused", configPath: "unused", channels: {} } as never,
			undefined,
			undefined,
			cursorPath,
			() => bot,
			client as never,
			async () => {},
			undefined,
			undefined,
			undefined,
			outbox,
		);
		adapter.adoptOwnedLease(lease);
		try {
			const engagement = decideInbound(message as never, bot, {});
			if (!engagement) throw new Error("expected adapter engagement");
			const image = adapter.processImage(message as never, engagement);
			await preflightEntered;
			await adapter.close();
			expect(await leaseHeld(home, "adapter-discord")).toBe(false);
			await saveRecoveryCursors(cursorPath, {
				recoveredThrough: { "successor-channel": "successor-watermark" },
				quarantined: {},
				knownDms: {},
				attempts: {},
				acknowledged: { "successor-id": { seq: 1, originKey: "discord/channel/successor-channel" } },
				deadLetters: [],
				deadLetterDigest: {},
				sequence: 1,
				gatewayDbIdentity: "successor-db",
			} as never);
			const successorCursor = await readFile(cursorPath, "utf8");
			releasePreflight();
			expect(await image).toBe("unavailable");
			expect(await readFile(cursorPath, "utf8")).toBe(successorCursor);
		} finally {
			releasePreflight();
			adapter.dispose();
			await lease.release();
		}
	});
}, 15_000);

test("close cancels a suspended recovery owner before it can send to the gateway", async () => {
	await withHome(async (home) => {
		const lease = await acquireLease(home, "adapter-discord");
		const outbox = new ImageOutbox(join(home, "image-outbox.json"));
		const channelId = "suspended-recovery-channel";
		const id = snowflakeFromTimestamp(Date.now() - 60_000);
		const now = Date.now();
		const watermark = snowflakeFromTimestamp(now - 90_000);
		const message = {
			id,
			content: "hello there",
			author: { id: "human", username: "human", bot: false },
			channel: { id: channelId, name: "general", isDMBased: () => false },
			mentions: { has: () => false },
			attachments: [],
			createdTimestamp: now - 60_000,
		};
		const cursorPath = join(home, "recovery-cursor.json");
		await saveRecoveryCursors(cursorPath, {
			recoveredThrough: { [channelId]: watermark },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: {},
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 0,
			gatewayDbIdentity: "test-db",
		} as never);
		let fetchEnteredResolve!: () => void;
		const fetchEntered = new Promise<void>((resolve) => {
			fetchEnteredResolve = resolve;
		});
		let releaseFetch!: () => void;
		const fetchGate = new Promise<void>((resolve) => {
			releaseFetch = resolve;
		});
		const chatSends: string[] = [];
		const client = {
			request: async (verb: string) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, pendingThreadRoots: [] };
				if (verb === "chat.send") chatSends.push(verb);
				return { turnId: null, engaged: false };
			},
		};
		const adapter = new ReconnectingGateway(
			"unused-socket",
			{
				channels: {
					fetch: async () => {
						fetchEnteredResolve();
						await fetchGate;
						return {
							id: channelId,
							messages: {
								fetch: async (query: unknown) => {
									if (typeof query === "object" && query !== null && "message" in query) return message;
									return [message];
								},
							},
						};
					},
				},
			} as never,
			{
				token: "unused",
				tokenFile: "unused",
				configPath: "unused",
				channels: { [channelId]: { engagement: "open" } },
			} as never,
			undefined,
			undefined,
			cursorPath,
			() => ({ id: "bot" }),
			client as never,
			async () => {},
			undefined,
			undefined,
			undefined,
			outbox,
		);
		adapter.adoptOwnedLease(lease);
		let pass: Promise<void> | undefined;
		try {
			pass = adapter.recoverMissedMessages();
			await fetchEntered;
			await adapter.close();
			expect(await leaseHeld(home, "adapter-discord")).toBe(false);
			releaseFetch();
			await pass;
			expect(chatSends).toEqual([]);
		} finally {
			releaseFetch();
			await pass?.catch(() => {});
			adapter.dispose();
			await lease.release();
		}
	});
}, 15_000);

test("close waits for an in-flight cursor save before releasing its owned lease", async () => {
	await withHome(async (home) => {
		const lease = await acquireLease(home, "adapter-discord");
		let saveEnteredResolve!: () => void;
		const saveEntered = new Promise<void>((resolve) => {
			saveEnteredResolve = resolve;
		});
		let releaseSave!: () => void;
		const saveGate = new Promise<void>((resolve) => {
			releaseSave = resolve;
		});
		const adapter = new ReconnectingGateway(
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
			new ImageOutbox(join(home, "image-outbox.json")),
			async () => {
				saveEnteredResolve();
				await saveGate;
			},
		);
		adapter.adoptOwnedLease(lease);
		try {
			(adapter as unknown as { persist: (state: unknown) => void }).persist({
				recoveredThrough: {},
				quarantined: {},
				knownDms: {},
				attempts: {},
				acknowledged: {},
				deadLetters: [],
				deadLetterDigest: {},
				sequence: 1,
			});
			await saveEntered;
			const closing = adapter.close();
			await Promise.resolve();
			expect(await leaseHeld(home, "adapter-discord")).toBe(true);
			releaseSave();
			await closing;
			expect(await leaseHeld(home, "adapter-discord")).toBe(false);
		} finally {
			releaseSave();
			adapter.dispose();
			await lease.release();
		}
	});
}, 15_000);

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
