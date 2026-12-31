import { afterEach, describe, expect, test } from "bun:test";
import { statSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	installUpStopEndpoint,
	parseUpStopControl,
	readUpStopControl,
	requestUpStopControl,
	resolveUpStopDirectory,
	UP_STOP_DIRECTORY_ENV,
	UP_STOP_SUN_PATH_MAX_BYTES,
	UP_STOP_TOKEN_ENV,
	upStopPathFits,
	upStopSocketPath,
	upStopTokenPath,
} from "../src/index";

const tempDirs: string[] = [];

const shortHomeBase = [tmpdir(), "/tmp", "/var/tmp"].find((base) => {
	try {
		return (
			statSync(base).isDirectory() &&
			upStopPathFits(upStopSocketPath(join(base, "gajaeway-stop-dir-XXXXXX", ".up-stop"), 9_999_999_999))
		);
	} catch {
		return false;
	}
});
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
		const directory = join(home, ".up-stop");
		const token = "launch-secret-token";
		const env = { [UP_STOP_DIRECTORY_ENV]: directory, [UP_STOP_TOKEN_ENV]: token };
		let stops = 0;
		const endpoint = await installUpStopEndpoint({ env, onStop: () => stops++ });
		expect(endpoint).toBeDefined();
		try {
			if (endpoint === undefined) throw new Error("endpoint not installed");
			expect(endpoint.socketPath).toBe(upStopSocketPath(directory, process.pid));
			expect(await readUpStopControl(directory, process.pid)).toEqual({
				socketPath: endpoint.socketPath,
				token,
			});
			expect((await readFile(upStopTokenPath(directory, process.pid), "utf8")).trim()).toBe(token);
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
		await expect(readFile(upStopTokenPath(directory, process.pid))).rejects.toMatchObject({ code: "ENOENT" });
	});

	test("removes the stop environment before any child is spawned", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-stop-env-"));
		tempDirs.push(home);
		const directory = join(home, ".up-stop");
		const token = "launch-secret-token";
		const marker = Buffer.from(JSON.stringify({ home, role: "daemon", cmd: "gajaeway-gateway" })).toString("base64url");
		const env: NodeJS.ProcessEnv = {
			PATH: process.env.PATH,
			GAJAEWAY_UP_LAUNCH: marker,
			[UP_STOP_DIRECTORY_ENV]: directory,
			[UP_STOP_TOKEN_ENV]: token,
		};
		const endpoint = await installUpStopEndpoint({ env, onStop: () => {} });
		try {
			expect(endpoint).toBeDefined();
			expect(env[UP_STOP_DIRECTORY_ENV]).toBeUndefined();
			expect(env[UP_STOP_TOKEN_ENV]).toBeUndefined();
			expect(env.GAJAEWAY_UP_LAUNCH).toBe(marker);
			const child = Bun.spawn([process.execPath, "-e", "process.stdout.write(JSON.stringify(process.env))"], {
				env,
				stdin: "ignore",
				stdout: "pipe",
				stderr: "ignore",
			});
			const output = await new Response(child.stdout).text();
			await child.exited;
			const childEnv = JSON.parse(output) as Record<string, string | undefined>;
			expect(childEnv[UP_STOP_DIRECTORY_ENV]).toBeUndefined();
			expect(childEnv[UP_STOP_TOKEN_ENV]).toBeUndefined();
			expect(childEnv.GAJAEWAY_UP_LAUNCH).toBe(marker);
			expect(output).not.toContain(token);
		} finally {
			await endpoint?.close();
		}
	});

	test.skipIf(shortHomeBase === undefined)(
		"prefers a private directory under home when the socket path fits",
		async () => {
			if (shortHomeBase === undefined) throw new Error("missing short home base");
			const home = await mkdtemp(join(shortHomeBase, "gajaeway-stop-dir-"));
			tempDirs.push(home);
			expect(upStopPathFits(upStopSocketPath(join(home, ".up-stop"), 9_999_999_999))).toBe(true);
			expect(await resolveUpStopDirectory(home)).toBe(join(home, ".up-stop"));
		},
	);

	test("falls back to a temp directory when the home socket path exceeds the platform limit", async () => {
		const longHome = join(tmpdir(), "a".repeat(60), "b".repeat(60), "home");
		expect(upStopPathFits(upStopSocketPath(join(longHome, ".up-stop"), 9_999_999_999))).toBe(false);
		const directory = await resolveUpStopDirectory(longHome);
		tempDirs.push(directory);
		expect(directory.startsWith(tmpdir())).toBe(true);
		expect(directory).not.toBe(join(longHome, ".up-stop"));
	});

	test("validates Unix socket path limits in UTF-8 bytes, including the terminator", () => {
		const multibyte = `/${"가".repeat(35)}`;
		expect(multibyte.length).toBeLessThan(UP_STOP_SUN_PATH_MAX_BYTES);
		expect(Buffer.byteLength(multibyte, "utf8")).toBeGreaterThan(UP_STOP_SUN_PATH_MAX_BYTES);
		expect(upStopPathFits(multibyte)).toBe(false);
		const atLimit = `/a${"b".repeat(101)}`;
		expect(atLimit.length).toBe(103);
		expect(upStopPathFits(atLimit)).toBe(true);
		expect(upStopPathFits(`${atLimit}c`)).toBe(false);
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
