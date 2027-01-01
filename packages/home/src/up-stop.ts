import { rmdirSync, unlinkSync } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createConnection, createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { dirname, isAbsolute, join } from "node:path";

/**
 * Ownership-bound stop control for `gajaeway up` children on platforms where
 * kernel pidfds are unavailable (macOS and older Linux kernels).
 *
 * Each launched role binds a Unix socket and writes its random per-launch token
 * in a 0600 file inside a private directory. `down` never signals by numeric
 * PID on those platforms: it authenticates to the exact instance's socket and
 * asks that instance to run its normal shutdown path. A hung instance that
 * cannot answer fails closed instead of matching a possibly reused PID.
 */

export const UP_STOP_DIRECTORY_ENV = "GAJAEWAY_UP_STOP_DIR";
export const UP_STOP_TOKEN_ENV = "GAJAEWAY_UP_STOP_TOKEN";
/** macOS `sun_path` is 104 bytes including the terminating NUL; stay valid everywhere. */
export const UP_STOP_SUN_PATH_MAX_BYTES = 104;

export interface UpStopControl {
	readonly socketPath: string;
	readonly token: string;
}

export type UpStopRequestOp = "ping" | "stop";

export interface UpStopResponse {
	readonly ok: boolean;
	readonly pid?: number;
	readonly reason?: string;
}

export interface InstalledUpStopEndpoint extends UpStopControl {
	close(): Promise<void>;
}

const MAX_MESSAGE_BYTES = 4096;
const TOKEN_PATTERN = /^[A-Za-z0-9_-]{8,128}$/;
/** Upper bound on decimal PID digits; used to decide whether a home socket path fits. */
const MAX_PID_TEXT = "9999999999";

export function isValidUpStopToken(value: unknown): value is string {
	return typeof value === "string" && TOKEN_PATTERN.test(value);
}

export function upStopSocketPath(directory: string, pid: number): string {
	return join(directory, `${pid}.sock`);
}

export function upStopTokenPath(directory: string, pid: number): string {
	return join(directory, `${pid}.token`);
}

/** Byte length of the NUL-terminated Unix socket path must stay within the platform limit. */
export function upStopPathFits(socketPath: string, maxBytes = UP_STOP_SUN_PATH_MAX_BYTES): boolean {
	return Buffer.byteLength(socketPath, "utf8") + 1 <= maxBytes;
}

/**
 * Prefers a private directory under the gateway home. Falls back to a short
 * per-launch temp directory only when the home path would exceed the platform
 * Unix socket path limit. The temp fallback assumes the OS temp directory is
 * not periodically cleaned under a long-running stack; if even that path is
 * too long, the role's endpoint install fails closed at startup.
 */
export async function resolveUpStopDirectory(home: string): Promise<string> {
	const homeDirectory = join(home, ".up-stop");
	if (upStopPathFits(upStopSocketPath(homeDirectory, Number(MAX_PID_TEXT)))) {
		await mkdir(homeDirectory, { recursive: true, mode: 0o700 });
		await chmod(homeDirectory, 0o700);
		return homeDirectory;
	}
	const tempDirectory = await mkdtemp(join(tmpdir(), "g"));
	await chmod(tempDirectory, 0o700);
	return tempDirectory;
}

export function parseUpStopControl(value: unknown): UpStopControl | undefined {
	if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
	const candidate = value as { socketPath?: unknown; token?: unknown };
	if (typeof candidate.socketPath !== "string" || !isAbsolute(candidate.socketPath)) return undefined;
	if (!isValidUpStopToken(candidate.token)) return undefined;
	return { socketPath: candidate.socketPath, token: candidate.token };
}

/** Reconstructs an orphaned role's stop control from its private token file. */
export async function readUpStopControl(directory: string, pid: number): Promise<UpStopControl | undefined> {
	if (!isAbsolute(directory) || !Number.isSafeInteger(pid) || pid <= 1) return undefined;
	try {
		const token = (await readFile(upStopTokenPath(directory, pid), "utf8")).trim();
		if (!isValidUpStopToken(token)) return undefined;
		return { socketPath: upStopSocketPath(directory, pid), token };
	} catch {
		return undefined;
	}
}

/**
 * Installs the stop endpoint for this process when `up` passed the control
 * environment. The environment variables are removed immediately so children
 * spawned later do not inherit the credential. Returns undefined for processes
 * started outside an `up` launch.
 */
export async function installUpStopEndpoint(options: {
	readonly env?: NodeJS.ProcessEnv;
	readonly onStop: () => void;
}): Promise<InstalledUpStopEndpoint | undefined> {
	const env = options.env ?? process.env;
	const directory = env[UP_STOP_DIRECTORY_ENV];
	const token = env[UP_STOP_TOKEN_ENV];
	delete env[UP_STOP_DIRECTORY_ENV];
	delete env[UP_STOP_TOKEN_ENV];
	if (directory === undefined && token === undefined) return undefined;
	if (typeof directory !== "string" || !isAbsolute(directory) || !isValidUpStopToken(token)) return undefined;
	const socketPath = upStopSocketPath(directory, process.pid);
	const tokenPath = upStopTokenPath(directory, process.pid);
	await mkdir(directory, { recursive: true, mode: 0o700 });
	await chmod(directory, 0o700);
	await rm(socketPath, { force: true });
	await rm(tokenPath, { force: true });
	await writeFile(tokenPath, `${token}\n`, { mode: 0o600 });
	await chmod(tokenPath, 0o600);

	let stopRequested = false;
	const server = createServer((socket) => {
		socket.setEncoding("utf8");
		socket.on("error", () => {});
		let buffer = "";
		let handled = false;
		socket.on("data", (chunk: string) => {
			if (handled) return;
			buffer += chunk;
			if (buffer.length > MAX_MESSAGE_BYTES) {
				socket.destroy();
				return;
			}
			const newline = buffer.indexOf("\n");
			if (newline < 0) return;
			handled = true;
			let parsed: unknown;
			try {
				parsed = JSON.parse(buffer.slice(0, newline));
			} catch {
				socket.end('{"ok":false,"error":"invalid_request"}\n');
				return;
			}
			if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
				socket.end('{"ok":false,"error":"invalid_request"}\n');
				return;
			}
			const request = parsed as { op?: unknown; token?: unknown };
			if (request.token !== token) {
				socket.end('{"ok":false,"error":"unauthorized"}\n');
				return;
			}
			const response = `${JSON.stringify({ ok: true, pid: process.pid })}\n`;
			if (request.op === "ping") {
				socket.end(response);
				return;
			}
			if (request.op === "stop") {
				if (stopRequested) {
					socket.end(response);
					return;
				}
				stopRequested = true;
				socket.end(response, () => {
					setImmediate(options.onStop);
				});
				return;
			}
			socket.end('{"ok":false,"error":"unsupported_op"}\n');
		});
	});
	try {
		await new Promise<void>((resolve, reject) => {
			const onError = (error: Error) => {
				server.off("listening", onListening);
				reject(error);
			};
			const onListening = () => {
				server.off("error", onError);
				resolve();
			};
			server.once("error", onError);
			server.once("listening", onListening);
			server.listen(socketPath);
		});
	} catch (error) {
		await rm(socketPath, { force: true }).catch(() => {});
		await rm(tokenPath, { force: true }).catch(() => {});
		throw error;
	}
	server.on("error", () => {});
	server.unref();

	const cleanup = () => {
		try {
			unlinkSync(socketPath);
		} catch {
			// Already removed or never created.
		}
		try {
			unlinkSync(tokenPath);
		} catch {
			// Already removed or never created.
		}
		try {
			rmdirSync(dirname(socketPath));
		} catch {
			// Still holds another role's socket or was not ours to remove.
		}
	};
	process.once("exit", cleanup);
	let closed = false;
	return {
		socketPath,
		token,
		async close() {
			if (closed) return;
			closed = true;
			process.off("exit", cleanup);
			await new Promise<void>((resolve) => server.close(() => resolve()));
			await rm(socketPath, { force: true });
			await rm(tokenPath, { force: true });
			try {
				rmdirSync(dirname(socketPath));
			} catch {
				// Still holds another role's socket or was not ours to remove.
			}
		},
	};
}

export async function requestUpStopControl(
	control: UpStopControl,
	op: UpStopRequestOp,
	options: { readonly expectedPid: number; readonly timeoutMs?: number },
): Promise<UpStopResponse> {
	const timeoutMs = Math.max(1, options.timeoutMs ?? 2_000);
	return await new Promise<UpStopResponse>((resolve) => {
		let settled = false;
		let socket: Socket | undefined;
		const finish = (result: UpStopResponse) => {
			if (settled) return;
			settled = true;
			clearTimeout(timer);
			socket?.destroy();
			resolve(result);
		};
		const timer = setTimeout(() => finish({ ok: false, reason: "timeout" }), timeoutMs);
		socket = createConnection({ path: control.socketPath });
		socket.setEncoding("utf8");
		socket.on("connect", () => {
			socket?.write(`${JSON.stringify({ op, token: control.token })}\n`);
		});
		let buffer = "";
		socket.on("data", (chunk: string) => {
			buffer += chunk;
			if (buffer.length > MAX_MESSAGE_BYTES) {
				finish({ ok: false, reason: "response_too_large" });
				return;
			}
			const newline = buffer.indexOf("\n");
			if (newline < 0) return;
			let parsed: unknown;
			try {
				parsed = JSON.parse(buffer.slice(0, newline));
			} catch {
				finish({ ok: false, reason: "invalid_response" });
				return;
			}
			if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
				finish({ ok: false, reason: "invalid_response" });
				return;
			}
			const body = parsed as { ok?: unknown; pid?: unknown; error?: unknown };
			if (body.ok !== true) {
				finish({ ok: false, reason: typeof body.error === "string" ? body.error : "rejected" });
				return;
			}
			if (body.pid !== options.expectedPid) {
				finish({ ok: false, reason: "pid_mismatch" });
				return;
			}
			finish({ ok: true, pid: options.expectedPid });
		});
		socket.on("error", (error) => {
			const code = (error as NodeJS.ErrnoException).code;
			const reason =
				code === "ENOENT"
					? "socket_missing"
					: code === "ECONNREFUSED"
						? "connection_refused"
						: (code ?? "socket_error");
			finish({ ok: false, reason });
		});
		socket.on("close", () => {
			if (!settled) finish({ ok: false, reason: "connection_closed" });
		});
	});
}
