import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	installUpStopEndpoint,
	parseUpStopControl,
	requestUpStopControl,
	UP_STOP_DIRECTORY_ENV,
	UP_STOP_TOKEN_ENV,
	upStopSocketPath,
} from "../src/index";

const tempDirs: string[] = [];
afterEach(async () => {
	while (tempDirs.length > 0) {
		const dir = tempDirs.pop();
		if (dir) await rm(dir, { recursive: true, force: true });
	}
});

describe("up stop control", () => {
	test("is absent for processes started without the up environment", async () => {
		expect(await installUpStopEndpoint({ env: {}, onStop: () => {} })).toBeUndefined();
		expect(
			await installUpStopEndpoint({ env: { [UP_STOP_DIRECTORY_ENV]: "/tmp/x" }, onStop: () => {} }),
		).toBeUndefined();
		expect(await installUpStopEndpoint({ env: { [UP_STOP_TOKEN_ENV]: "short" }, onStop: () => {} })).toBeUndefined();
	});

	test("binds a per-launch socket, answers ping for its exact PID, and invokes onStop once for an authenticated stop", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-stop-control-"));
		tempDirs.push(home);
		const token = "launch-secret-token";
		const env = { [UP_STOP_DIRECTORY_ENV]: join(home, ".up-stop"), [UP_STOP_TOKEN_ENV]: token };
		let stops = 0;
		const endpoint = await installUpStopEndpoint({ env, onStop: () => stops++ });
		expect(endpoint).toBeDefined();
		try {
			if (endpoint === undefined) throw new Error("endpoint not installed");
			expect(endpoint.socketPath).toBe(upStopSocketPath(env[UP_STOP_DIRECTORY_ENV], token, process.pid));
			const ping = await requestUpStopControl(endpoint, "ping", { expectedPid: process.pid });
			expect(ping).toEqual({ ok: true, pid: process.pid });
			const unauthorized = await requestUpStopControl({ ...endpoint, token: "wrong-token" }, "stop", {
				expectedPid: process.pid,
			});
			expect(unauthorized).toEqual({ ok: false, reason: "unauthorized" });
			expect(stops).toBe(0);
			const stop = await requestUpStopControl(endpoint, "stop", { expectedPid: process.pid });
			expect(stop).toEqual({ ok: true, pid: process.pid });
			for (let attempt = 0; attempt < 50 && stops === 0; attempt++) await Bun.sleep(5);
			expect(stops).toBe(1);
		} finally {
			await endpoint?.close();
		}
		await expect(readFile(endpoint?.socketPath ?? "")).rejects.toMatchObject({ code: "ENOENT" });
	});

	test("rejects a response from a different PID", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-stop-wrong-pid-"));
		tempDirs.push(home);
		const socketPath = join(home, "wrong-pid.sock");
		const server = createServer((socket) => {
			socket.setEncoding("utf8");
			socket.on("data", () => {
				socket.end('{"ok":true,"pid":424242}\n');
			});
		});
		await new Promise<void>((resolve, reject) => {
			server.once("error", reject);
			server.listen(socketPath, resolve);
		});
		try {
			const result = await requestUpStopControl({ socketPath, token: "launch-secret-token" }, "ping", {
				expectedPid: 123,
				timeoutMs: 200,
			});
			expect(result).toEqual({ ok: false, reason: "pid_mismatch" });
		} finally {
			await new Promise<void>((resolve) => server.close(() => resolve()));
		}
	});

	test("reports a missing socket and rejects malformed control records", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-stop-missing-"));
		tempDirs.push(home);
		const result = await requestUpStopControl(
			{ socketPath: join(home, "missing.sock"), token: "launch-secret-token" },
			"ping",
			{ expectedPid: 123, timeoutMs: 200 },
		);
		expect(result.ok).toBe(false);
		expect(["socket_missing", "connection_refused"]).toContain(result.reason ?? "");
		expect(parseUpStopControl({ socketPath: "relative.sock", token: "launch-secret-token" })).toBeUndefined();
		expect(parseUpStopControl({ socketPath: join(home, "x.sock"), token: "" })).toBeUndefined();
		expect(parseUpStopControl(null)).toBeUndefined();
		expect(parseUpStopControl({ socketPath: join(home, "x.sock"), token: "launch-secret-token" })).toEqual({
			socketPath: join(home, "x.sock"),
			token: "launch-secret-token",
		});
	});
});
