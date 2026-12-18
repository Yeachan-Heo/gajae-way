import { dlopen, FFIType, read } from "bun:ffi";
import { constants } from "node:fs";
import { type FileHandle, lstat, mkdir, open, readFile, rename, rmdir, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";
import { homeLayout, type LeaseName } from "./layout";

/**
 * The one ownership primitive in gajae-way. A lease is an exclusive,
 * non-blocking kernel flock on a permanent file under $GAJAEWAY_HOME/leases.
 * Only the kernel releases it (close or process exit); the file is never
 * unlinked and no PID liveness check ever decides ownership. The owner record
 * inside the file is diagnostic only.
 */

const LOCK_EX = 2;
const LOCK_NB = 4;
const F_GETFD = 1;
const FD_CLOEXEC = 1;
const MAX_OWNER_BYTES = 4096;
const PATH_GUARD_MARKER = "gajae-way-path-guard\n";
const PATH_GUARD_MARKER_FILE = ".gajae-path-guard";

interface Platform {
	readonly library: string;
	readonly errnoSymbol: "__error" | "__errno_location";
	readonly oCloexec: number;
	readonly ewouldblock: number;
}

const PLATFORMS: Partial<Record<NodeJS.Platform, Platform>> = {
	darwin: { library: "/usr/lib/libSystem.B.dylib", errnoSymbol: "__error", oCloexec: 0x1000000, ewouldblock: 35 },
	linux: { library: "libc.so.6", errnoSymbol: "__errno_location", oCloexec: 0o2000000, ewouldblock: 11 },
};

interface Libc {
	readonly platform: Platform;
	flock(fd: number, operation: number): number;
	getfd(fd: number): number;
	errno(): number;
}

let libc: Libc | undefined;

// A held lease must never be closed by garbage collection: that would drop the
// kernel lock while the owner still believes it holds it. Held handles stay
// reachable here until release().
const heldHandles = new Set<FileHandle>();

function loadLibc(name: string): Libc {
	if (libc) return libc;
	const platform = PLATFORMS[process.platform];
	if (!platform) throw new LeaseError("lease_unsupported", name, "dlopen", process.platform);
	const symbols = {
		flock: { args: [FFIType.i32, FFIType.i32], returns: FFIType.i32 },
		// F_GETFD takes no third argument, so calling the variadic fcntl with
		// two fixed arguments is ABI-safe on every supported platform.
		fcntl: { args: [FFIType.i32, FFIType.i32], returns: FFIType.i32 },
		[platform.errnoSymbol]: { args: [], returns: FFIType.ptr },
	} as const;
	const library = dlopen(platform.library, symbols);
	const errnoLocation = library.symbols[platform.errnoSymbol] as unknown as () => number;
	libc = {
		platform,
		flock: (fd, operation) => library.symbols.flock(fd, operation),
		getfd: (fd) => library.symbols.fcntl(fd, F_GETFD),
		errno: () => read.i32(errnoLocation() as never, 0),
	};
	return libc;
}

export interface LeaseOwner {
	readonly pid: number;
	readonly token: string;
	readonly startedAt: string;
}

export class LeaseHeldError extends Error {
	readonly code = "lease_held";
	constructor(
		readonly name: LeaseName,
		readonly owner: LeaseOwner | undefined,
	) {
		super(`lease_held name=${name}${owner ? ` owner_pid=${owner.pid} since=${owner.startedAt}` : ""}`);
	}
}

export class LeaseError extends Error {
	constructor(
		readonly code: "lease_failed" | "lease_unsupported",
		readonly name: string,
		readonly syscall: string,
		readonly errno: number | string,
	) {
		super(`${code} name=${name} syscall=${syscall} errno=${errno}`);
	}
}

export interface Lease extends AsyncDisposable {
	readonly name: LeaseName;
	readonly token: string;
	readonly path: string;
	/** Closes the descriptor; the kernel drops the lock. Idempotent. Never unlinks. */
	release(): Promise<void>;
}

type LeaseOpenMode = "existing" | "create";

async function openLeaseFile(
	path: string,
	name: string,
	lib: Libc,
	openMode: LeaseOpenMode,
	options: { readonly allowExtraLinks?: boolean } = {},
): Promise<FileHandle> {
	const flags =
		constants.O_RDWR | constants.O_NOFOLLOW | lib.platform.oCloexec | (openMode === "existing" ? 0 : constants.O_CREAT);
	let handle: FileHandle;
	try {
		handle = await open(path, flags, 0o600);
	} catch (error) {
		const code = (error as NodeJS.ErrnoException).code ?? String(error);
		throw new LeaseError("lease_failed", name, "open", code);
	}
	try {
		const info = await handle.stat();
		if (!info.isFile() || info.nlink < 1 || (!options.allowExtraLinks && info.nlink !== 1))
			throw new LeaseError("lease_failed", name, "fstat", "not_regular_file");
		const fdFlags = lib.getfd(handle.fd);
		if (fdFlags < 0 || (fdFlags & FD_CLOEXEC) === 0)
			throw new LeaseError("lease_failed", name, "fcntl", fdFlags < 0 ? lib.errno() : "cloexec_missing");
		return handle;
	} catch (error) {
		await handle.close();
		throw error;
	}
}

function tryLock(handle: FileHandle, name: string, lib: Libc): boolean {
	if (lib.flock(handle.fd, LOCK_EX | LOCK_NB) === 0) return true;
	const errno = lib.errno();
	if (errno === lib.platform.ewouldblock) return false;
	throw new LeaseError("lease_failed", name, "flock", errno);
}

function parseOwner(raw: string): LeaseOwner | undefined {
	if (!raw.trim() || raw.length > MAX_OWNER_BYTES) return undefined;
	try {
		const value = JSON.parse(raw) as Partial<LeaseOwner>;
		if (Number.isSafeInteger(value.pid) && typeof value.token === "string" && typeof value.startedAt === "string")
			return { pid: value.pid as number, token: value.token, startedAt: value.startedAt };
	} catch {}
	return undefined;
}

/** Diagnostic read of the owner record. Takes no lock and decides nothing. */
export async function readLeaseOwner(home: string, name: LeaseName): Promise<LeaseOwner | undefined> {
	try {
		return parseOwner(await readFile(homeLayout(home).lease(name), "utf8"));
	} catch {
		return undefined;
	}
}

/**
 * Probe: true when some open file description holds the lease. Uses its own
 * descriptor and closes it; never touches a holder's descriptor.
 */
export async function leaseHeld(home: string, name: LeaseName): Promise<boolean> {
	const lib = loadLibc(name);
	let handle: FileHandle;
	try {
		handle = await openLeaseFile(homeLayout(home).lease(name), name, lib, "existing");
	} catch (error) {
		if (error instanceof LeaseError && error.syscall === "open" && error.errno === "ENOENT") return false;
		throw error;
	}
	try {
		return !tryLock(handle, name, lib);
	} finally {
		await handle.close();
	}
}

/** Non-blocking. Throws LeaseHeldError only on contention; every other failure is a LeaseError. */
export async function acquireLease(home: string, name: LeaseName): Promise<Lease> {
	const lib = loadLibc(name);
	const layout = homeLayout(home);
	try {
		await mkdir(layout.leasesDir, { recursive: true, mode: 0o700 });
	} catch (error) {
		throw new LeaseError("lease_failed", name, "mkdir", (error as NodeJS.ErrnoException).code ?? String(error));
	}
	const path = layout.lease(name);
	const handle = await openLeaseFile(path, name, lib, "create");
	try {
		if (!tryLock(handle, name, lib)) throw new LeaseHeldError(name, await readLeaseOwner(home, name));
		const owner: LeaseOwner = { pid: process.pid, token: crypto.randomUUID(), startedAt: new Date().toISOString() };
		const bytes = Buffer.from(`${JSON.stringify(owner)}\n`);
		try {
			await handle.truncate(0);
			let offset = 0;
			while (offset < bytes.length) {
				const { bytesWritten } = await handle.write(bytes, offset, bytes.length - offset, offset);
				if (bytesWritten === 0) throw new Error("short write");
				offset += bytesWritten;
			}
			await handle.sync();
		} catch (error) {
			throw new LeaseError("lease_failed", name, "write", (error as NodeJS.ErrnoException).code ?? String(error));
		}
		heldHandles.add(handle);
		let released = false;
		const release = async () => {
			if (released) return;
			released = true;
			heldHandles.delete(handle);
			await handle.close();
		};
		return { name, token: owner.token, path, release, [Symbol.asyncDispose]: release };
	} catch (error) {
		await handle.close();
		throw error;
	}
}

export interface PathGuard extends AsyncDisposable {
	readonly path: string;
	/** Removes the guard directory when it still names this guard's directory, then closes the descriptor. Idempotent. */
	release(): Promise<void>;
}

function sameFileIdentity(
	opened: { readonly dev: number | bigint; readonly ino: number | bigint } | undefined,
	current: { readonly dev: number | bigint; readonly ino: number | bigint } | undefined,
): boolean {
	return opened !== undefined && current !== undefined && opened.dev === current.dev && opened.ino === current.ino;
}

async function closeAndUnlinkOwnedPath(handle: FileHandle, path: string): Promise<void> {
	try {
		const [opened, current] = await Promise.all([
			handle.stat().catch(() => undefined),
			lstat(path).catch(() => undefined),
		]);
		if (sameFileIdentity(opened, current)) await unlink(path).catch(() => undefined);
	} finally {
		await handle.close().catch(() => undefined);
	}
}

async function readGuardMarker(handle: FileHandle): Promise<boolean> {
	const info = await handle.stat();
	if (info.size !== PATH_GUARD_MARKER.length) return false;
	const buffer = Buffer.alloc(PATH_GUARD_MARKER.length);
	const { bytesRead } = await handle.read(buffer, 0, buffer.length, 0);
	return bytesRead === buffer.length && buffer.toString("utf8") === PATH_GUARD_MARKER;
}

async function writeGuardMarker(handle: FileHandle, path: string): Promise<void> {
	const bytes = Buffer.from(PATH_GUARD_MARKER);
	try {
		await handle.truncate(0);
		let offset = 0;
		while (offset < bytes.length) {
			const { bytesWritten } = await handle.write(bytes, offset, bytes.length - offset, offset);
			if (bytesWritten === 0) throw new Error("short write");
			offset += bytesWritten;
		}
		await handle.sync();
	} catch (error) {
		throw new LeaseError("lease_failed", path, "write", (error as NodeJS.ErrnoException).code ?? String(error));
	}
}

async function openGuardMarker(markerPath: string, path: string, lib: Libc): Promise<FileHandle | undefined> {
	try {
		return await openLeaseFile(markerPath, path, lib, "existing");
	} catch (error) {
		if (error instanceof LeaseError && error.syscall === "open") {
			if (["ENOENT", "ENOTDIR", "ELOOP", "EISDIR"].includes(String(error.errno))) return undefined;
		}
		if (error instanceof LeaseError && error.syscall === "fstat" && error.errno === "not_regular_file")
			return undefined;
		throw error;
	}
}

function pathGuardHandle(
	handle: FileHandle,
	path: string,
	directory: { readonly dev: number | bigint; readonly ino: number | bigint },
): PathGuard {
	const markerPath = join(path, PATH_GUARD_MARKER_FILE);
	heldHandles.add(handle);
	let released = false;
	const release = async () => {
		if (released) return;
		released = true;
		heldHandles.delete(handle);
		try {
			const [opened, currentMarker] = await Promise.all([
				handle.stat().catch(() => undefined),
				lstat(markerPath).catch(() => undefined),
			]);
			if (currentMarker?.isFile() && sameFileIdentity(opened, currentMarker))
				await unlink(markerPath).catch(() => undefined);
			const currentDirectory = await lstat(path).catch(() => undefined);
			if (currentDirectory?.isDirectory() && sameFileIdentity(directory, currentDirectory))
				await rmdir(path).catch(() => undefined);
		} finally {
			await handle.close();
		}
	};
	return { path, release, [Symbol.asyncDispose]: release };
}

/**
 * Transient kernel-flock guard for an arbitrary path (for example a Git
 * `.lock` path). The path is published atomically with mkdir, so a
 * non-cooperating writer that also relies on exclusive path existence observes
 * contention and a concurrent native lock cannot be overwritten. A marker file
 * inside the guard directory is written and locked before it is moved into
 * place; contenders serialize on its kernel flock. An existing guard directory
 * is only reclaimed when it carries our complete marker and no process holds
 * its flock; anything else is left untouched and treated as locked. Release
 * removes only the marker inode this guard opened and the guard directory it
 * created, never any other file.
 */
export async function acquirePathGuard(path: string): Promise<PathGuard | undefined> {
	const lib = loadLibc(path);
	const directory = dirname(path);
	try {
		await mkdir(directory, { recursive: true, mode: 0o700 });
	} catch (error) {
		throw new LeaseError("lease_failed", path, "mkdir", (error as NodeJS.ErrnoException).code ?? String(error));
	}
	const markerPath = join(path, PATH_GUARD_MARKER_FILE);
	for (let attempt = 0; attempt < 4; attempt++) {
		let current: Awaited<ReturnType<typeof lstat>> | undefined;
		try {
			current = await lstat(path);
		} catch (error) {
			const code = (error as NodeJS.ErrnoException).code ?? String(error);
			if (code !== "ENOENT") throw new LeaseError("lease_failed", path, "lstat", code);
		}
		if (current !== undefined) {
			if (!current.isDirectory()) return undefined;
			const existing = await openGuardMarker(markerPath, path, lib);
			if (existing === undefined) return undefined;
			try {
				if (!tryLock(existing, path, lib)) {
					await existing.close();
					return undefined;
				}
				let marked: boolean;
				try {
					marked = await readGuardMarker(existing);
				} catch (error) {
					throw new LeaseError("lease_failed", path, "read", (error as NodeJS.ErrnoException).code ?? String(error));
				}
				if (!marked) {
					await existing.close();
					return undefined;
				}
				const [opened, currentMarker, currentDirectory] = await Promise.all([
					existing.stat().catch(() => undefined),
					lstat(markerPath).catch(() => undefined),
					lstat(path).catch(() => undefined),
				]);
				if (
					!sameFileIdentity(opened, currentMarker) ||
					!sameFileIdentity(current, currentDirectory) ||
					!currentDirectory?.isDirectory()
				) {
					await existing.close();
					continue;
				}
				return pathGuardHandle(existing, path, currentDirectory);
			} catch (error) {
				await existing.close().catch(() => undefined);
				throw error;
			}
		}
		try {
			await mkdir(path, { mode: 0o700 });
		} catch (error) {
			const code = (error as NodeJS.ErrnoException).code ?? String(error);
			if (code === "EEXIST") continue;
			throw new LeaseError("lease_failed", path, "mkdir", code);
		}
		const tempPath = join(path, `.${PATH_GUARD_MARKER_FILE}-${crypto.randomUUID()}`);
		let tempHandle: FileHandle | undefined;
		try {
			const directoryInfo = await lstat(path);
			if (!directoryInfo.isDirectory()) throw new LeaseError("lease_failed", path, "lstat", "not_directory");
			tempHandle = await openLeaseFile(tempPath, path, lib, "create");
			if (!tryLock(tempHandle, path, lib)) throw new LeaseError("lease_failed", path, "flock", "busy");
			await writeGuardMarker(tempHandle, path);
			await rename(tempPath, markerPath);
			const held = tempHandle;
			tempHandle = undefined;
			return pathGuardHandle(held, path, directoryInfo);
		} catch (error) {
			if (tempHandle !== undefined) await closeAndUnlinkOwnedPath(tempHandle, tempPath).catch(() => undefined);
			else await unlink(tempPath).catch(() => undefined);
			await rmdir(path).catch(() => undefined);
			if (error instanceof LeaseError) throw error;
			throw new LeaseError("lease_failed", path, "guard", (error as NodeJS.ErrnoException).code ?? String(error));
		}
	}
	return undefined;
}

/** For processes whose only correct response to contention is to exit and let the service manager retry. */
export function exitOnLeaseHeld(
	error: LeaseHeldError,
	log: (line: string) => void = (line) => console.error(line),
): never {
	log(error.message);
	process.exit(1);
}
