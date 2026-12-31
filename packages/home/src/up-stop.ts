import { rmdirSync, unlinkSync } from "node:fs";
import { chmod, mkdir, rm } from "node:fs/promises";
import { createConnection, createServer, type Socket } from "node:net";
import { dirname, isAbsolute, join } from "node:path";

/**
 * Ownership-bound stop control for `gajaeway up` children on platforms where
 * kernel pidfds are unavailable (macOS and older Linux kernels).
 *
 * Each launched role binds a Unix socket with a compact per-launch name and
 * a random per-launch token. `down` never signals by numeric PID on those
 * platforms: it authenticates to the exact instance's socket and asks that
 * instance to run its normal shutdown path. A hung instance that cannot answer
 * fails closed instead of matching a possibly reused PID.
 */

export const UP_STOP_DIRECTORY_ENV = "GAJAEWAY_UP_STOP_DIR";
export const UP_STOP_TOKEN_ENV = "GAJAEWAY_UP_STOP_TOKEN";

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

export function isValidUpStopToken(value: unknown): value is string {
	return typeof value === "string" && TOKEN_PATTERN.test(value);
}

export function upStopSocketPath(directory: string, token: string, pid: number): string {
	// Unix socket paths are short on macOS (sun_path is 104 bytes); keep the
	// filename compact because the runtime directory is per launch.
	const suffix = token.replace(/[^A-Za-z0-9]/g, "").slice(0, 6);
	return join(directory, `${pid}-${suffix}.sock`);
}

export function parseUpStopControl(value: unknown): UpStopControl | undefined {
	if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
	const candidate = value as { socketPath?: unknown; token?: unknown };
	if (typeof candidate.socketPath !== "string" || !isAbsolute(candidate.socketPath)) return undefined;
	if (!isValidUpStopToken(candidate.token)) return undefined;
	return { socketPath: candidate.socketPath, token: candidate.token };
}

/**
 * Installs the stop endpoint for this process when `up` passed the control
 * environment. Returns undefined for processes started outside an `up` launch.
 */
export async function installUpStopEndpoint(options: {
	readonly env?: NodeJS.ProcessEnv;
	readonly onStop: () => void;
}): Promise<InstalledUpStopEndpoint | undefined> {
	const env = options.env ?? process.env;
	const directory = env[UP_STOP_DIRECTORY_ENV];
	const token = env[UP_STOP_TOKEN_ENV];
	if (directory === undefined && token === undefined) return undefined;
	if (typeof directory !== "string" || !isAbsolute(directory) || !isValidUpStopToken(token)) return undefined;
	const socketPath = upStopSocketPath(directory, token, process.pid);
	await mkdir(directory, { recursive: true, mode: 0o700 });
	await chmod(directory, 0o700);
	await rm(socketPath, { force: true });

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
