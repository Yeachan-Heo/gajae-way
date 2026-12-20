import { afterEach, expect, spyOn, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { encodeFrame, PROFILE_VERSION, ProtocolError } from "@gajae-gateway/protocol";
import { GajaewayClient } from "../src/client";

const servers: Server[] = [];
const homes: string[] = [];

afterEach(async () => {
	for (const server of servers.splice(0)) await new Promise<void>((resolve) => server.close(() => resolve()));
	for (const home of homes.splice(0)) await rm(home, { recursive: true, force: true });
});

async function temporarySocket(): Promise<{ home: string; path: string }> {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-sdk-backoff-"));
	homes.push(home);
	return { home, path: join(home, "gateway.sock") };
}

async function startGateway(path: string): Promise<Server> {
	const server = createServer((socket) => {
		let negotiated = false;
		socket.on("data", () => {
			if (negotiated) return;
			negotiated = true;
			socket.write(
				encodeFrame({
					v: PROFILE_VERSION,
					type: "negotiated",
					payload: { profileVersion: PROFILE_VERSION, capabilities: [] },
				}),
			);
		});
	});
	await new Promise<void>((resolve, reject) => {
		server.once("error", reject);
		server.listen(path, resolve);
	});
	servers.push(server);
	return server;
}

test("connectSocketWithBackoff retries until a late Unix socket appears", async () => {
	const { path } = await temporarySocket();
	const retries: Array<{ attempt: number; delayMs: number }> = [];
	let serverStarting = false;
	let server: Server | undefined;
	const clientPromise = GajaewayClient.connectSocketWithBackoff(path, {
		initialMs: 5,
		maxMs: 10,
		clientName: "backoff-test",
		onRetry: (attempt, delayMs) => {
			retries.push({ attempt, delayMs });
			if (!serverStarting) {
				serverStarting = true;
				void startGateway(path).then((started) => {
					server = started;
				});
			}
		},
	});
	const client = await clientPromise;
	try {
		expect(retries.length).toBeGreaterThan(0);
		expect(retries.map(({ attempt }) => attempt)).toEqual(retries.map((_, index) => index + 1));
	} finally {
		await client.close();
		const started = server;
		if (started) {
			await new Promise<void>((resolve) => started.close(() => resolve()));
			const index = servers.indexOf(started);
			if (index >= 0) servers.splice(index, 1);
		}
	}
});

test("connectSocketWithBackoff doubles delays and respects the maximum cap", async () => {
	const { path } = await temporarySocket();
	const controller = new AbortController();
	const retries: number[] = [];
	await expect(
		GajaewayClient.connectSocketWithBackoff(path, {
			initialMs: 5,
			maxMs: 12,
			signal: controller.signal,
			onRetry: (_attempt, delayMs) => {
				retries.push(delayMs);
				if (retries.length === 4) controller.abort();
			},
		}),
	).rejects.toThrow("client connection aborted");
	expect(retries).toEqual([5, 10, 12, 12]);
});

test("connectSocketWithBackoff rejects with the last error when its deadline expires", async () => {
	const failures = [new Error("first socket failure"), new Error("last socket failure")];
	let calls = 0;
	const connectSocket = spyOn(GajaewayClient, "connectSocket").mockImplementation(async () => {
		throw failures[Math.min(calls++, failures.length - 1)];
	});
	const retries: Array<{ attempt: number; delayMs: number; error: unknown }> = [];
	try {
		await expect(
			GajaewayClient.connectSocketWithBackoff("unused", {
				initialMs: 5,
				maxMs: 5,
				deadlineMs: 25,
				onRetry: (attempt, delayMs, error) => retries.push({ attempt, delayMs, error }),
			}),
		).rejects.toBe(failures.at(-1));
		expect(retries.length).toBeGreaterThan(0);
		expect(retries.at(-1)?.error).toBe(failures.at(-1));
		expect(retries.every(({ delayMs }) => delayMs <= 5)).toBe(true);
	} finally {
		connectSocket.mockRestore();
	}
});

test("connectSocketWithBackoff fails fast on permanent negotiation rejection", async () => {
	const rejection = new ProtocolError(
		"missing_required_capability",
		"server lacks required capabilities: work.retire.preserve",
	);
	const connectSocket = spyOn(GajaewayClient, "connectSocket").mockRejectedValue(rejection);
	const retries: number[] = [];
	try {
		await expect(
			GajaewayClient.connectSocketWithBackoff("unused", {
				initialMs: 5,
				maxMs: 5,
				deadlineMs: 100,
				onRetry: (attempt) => retries.push(attempt),
			}),
		).rejects.toBe(rejection);
		expect(connectSocket).toHaveBeenCalledTimes(1);
		expect(retries).toEqual([]);
	} finally {
		connectSocket.mockRestore();
	}
});

test("connectSocketWithBackoff aborts promptly while waiting between attempts", async () => {
	const { path } = await temporarySocket();
	const controller = new AbortController();
	let retry!: () => void;
	const retrying = new Promise<void>((resolve) => {
		retry = resolve;
	});
	let attempts = 0;
	const connecting = GajaewayClient.connectSocketWithBackoff(path, {
		initialMs: 10_000,
		signal: controller.signal,
		onRetry: () => {
			attempts++;
			retry();
		},
	});
	await retrying;
	controller.abort();
	await expect(connecting).rejects.toThrow("client connection aborted");
	expect(attempts).toBe(1);
});
