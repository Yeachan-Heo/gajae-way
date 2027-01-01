import { dlopen, FFIType, read } from "bun:ffi";
import { constants } from "node:fs";
import {
	type FileHandle,
	lstat,
	mkdir,
	mkdtemp,
	open,
	readdir,
	readFile,
	rename,
	rmdir,
	unlink,
} from "node:fs/promises";
import { basename, dirname, join } from "node:path";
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
const AT_FDCWD = -100;
const RENAME_NOREPLACE = 1;
const RENAME_EXCL = 0x00000004;
const EEXIST = 17;
const ENOSYS = 38;

interface Platform {
	readonly library: string;
	readonly errnoSymbol: "__error" | "__errno_location";
	readonly oCloexec: number;
	readonly ewouldblock: number;
	readonly renameAt2: boolean;
	readonly renameNoReplaceFlags: number;
}

const PLATFORMS: Partial<Record<NodeJS.Platform, Platform>> = {
	darwin: {
		library: "/usr/lib/libSystem.B.dylib",
		errnoSymbol: "__error",
		oCloexec: 0x1000000,
		ewouldblock: 35,
		renameAt2: false,
		renameNoReplaceFlags: RENAME_EXCL,
	},
	linux: {
		library: "libc.so.6",
		errnoSymbol: "__errno_location",
		oCloexec: 0o2000000,
		ewouldblock: 11,
		renameAt2: true,
		renameNoReplaceFlags: RENAME_NOREPLACE,
	},
};

type RenameNoReplace = (from: string, to: string) => number;

interface Libc {
	readonly platform: Platform;
	flock(fd: number, operation: number): number;
	getfd(fd: number): number;
	errno(): number;
}

let libc: Libc | undefined;
let renameSupport: { readonly platform: Platform; readonly rename: RenameNoReplace | undefined } | undefined;
let forceRenameUnavailableForTests = false;
let forceRenameSyscallUnavailableForTests = false;
const LINUX_RENAMEAT2_SYSCALLS: Readonly<Record<string, number>> = {
	x64: 316,
	arm64: 276,
	riscv64: 276,
	arm: 382,
	ia32: 353,
	ppc64: 357,
	s390x: 347,
};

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

/**
 * The no-replace directory rename is only needed to publish path guards. Resolve
 * it lazily and keep it out of the shared lease loader: Bun resolves FFI symbols
 * eagerly during dlopen, and Linux glibc only gained the `renameat2` wrapper in
 * 2.28, while the documented runtime baseline still includes older glibc hosts.
 * On those hosts the same kernel operation is reached through libc's variadic
 * `syscall()` entry point when the libc wrapper symbol is absent.
 */
function resolveSymbolRenameNoReplace(platform: Platform): RenameNoReplace | undefined {
	try {
		if (platform.renameAt2) {
			const renameLibrary = dlopen(platform.library, {
				renameat2: {
					args: [FFIType.i32, FFIType.cstring, FFIType.i32, FFIType.cstring, FFIType.u32],
					returns: FFIType.i32,
				},
			} as const);
			const renameat2 = renameLibrary.symbols.renameat2 as unknown as (
				oldDir: number,
				from: string,
				newDir: number,
				to: string,
				flags: number,
			) => number;
			return (from: string, to: string) => renameat2(AT_FDCWD, from, AT_FDCWD, to, platform.renameNoReplaceFlags);
		}
		const renameLibrary = dlopen(platform.library, {
			renamex_np: {
				args: [FFIType.cstring, FFIType.cstring, FFIType.u32],
				returns: FFIType.i32,
			},
		} as const);
		const renamex = renameLibrary.symbols.renamex_np as unknown as (from: string, to: string, flags: number) => number;
		return (from: string, to: string) => renamex(from, to, platform.renameNoReplaceFlags);
	} catch {
		return undefined;
	}
}

function resolveSyscallRenameNoReplace(platform: Platform): RenameNoReplace | undefined {
	if (!platform.renameAt2) return undefined;
	const syscallNumber = LINUX_RENAMEAT2_SYSCALLS[process.arch];
	if (syscallNumber === undefined) return undefined;
	try {
		const syscallLibrary = dlopen(platform.library, {
			syscall: {
				args: [FFIType.i64, FFIType.i32, FFIType.cstring, FFIType.i32, FFIType.cstring, FFIType.u32],
				returns: FFIType.i64,
			},
		} as const);
		const syscall = syscallLibrary.symbols.syscall as unknown as (
			number: number,
			oldDir: number,
			from: string,
			newDir: number,
			to: string,
			flags: number,
		) => number | bigint;
		return (from: string, to: string) =>
			Number(syscall(syscallNumber, AT_FDCWD, from, AT_FDCWD, to, platform.renameNoReplaceFlags));
	} catch {
		return undefined;
	}
}

function loadRenameNoReplace(platform: Platform): RenameNoReplace | undefined {
	if (renameSupport?.platform === platform) return renameSupport.rename;
	const symbolRename = forceRenameUnavailableForTests ? undefined : resolveSymbolRenameNoReplace(platform);
	const rename =
		symbolRename ?? (forceRenameSyscallUnavailableForTests ? undefined : resolveSyscallRenameNoReplace(platform));
	renameSupport = { platform, rename };
	return rename;
}

/** Internal test seam for hosts whose libc lacks the optional no-replace rename wrapper symbol. */
export function setRenameNoReplaceUnavailableForTests(unavailable: boolean): void {
	forceRenameUnavailableForTests = unavailable;
	renameSupport = undefined;
}

/** Internal test seam for hosts whose libc and kernel cannot reach renameat2 at all. */
export function setSyscallRenameUnavailableForTests(unavailable: boolean): void {
	forceRenameSyscallUnavailableForTests = unavailable;
	renameSupport = undefined;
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

export interface FileLock extends AsyncDisposable {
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

/**
 * Non-blocking exclusive kernel flock on an arbitrary file, creating it 0600
 * when absent. Used for cross-process serialization that is not one of the
 * home ownership leases (for example, the healthcheck state sequence).
 */
export async function tryLockFile(path: string): Promise<FileLock | undefined> {
	const name = "file-lock";
	const lib = loadLibc(name);
	const handle = await openLeaseFile(path, name, lib, "create");
	let locked = false;
	try {
		locked = tryLock(handle, name, lib);
		if (!locked) {
			await handle.close();
			return undefined;
		}
		heldHandles.add(handle);
		let released = false;
		const release = async () => {
			if (released) return;
			released = true;
			heldHandles.delete(handle);
			await handle.close();
		};
		return { release, [Symbol.asyncDispose]: release };
	} catch (error) {
		if (locked) heldHandles.delete(handle);
		await handle.close().catch(() => {});
		throw error;
	}
}

export type PathGuardPhase =
	| "publication-before-rename"
	| "publication-after-rename"
	| "release-before-rename"
	| "release-after-rename";

/** Internal fault-injection seam for crash-window tests. */
export type PathGuardPhaseHook = (phase: PathGuardPhase) => void | Promise<void>;

function pathGuardStagingPrefix(path: string): string {
	return `.${basename(path)}.gajae-guard-`;
}

/**
 * Removes only complete, marker-owned staging directories stranded by a crash
 * before guard publication. A staging directory is reclaimed only when it is a
 * real directory containing exactly our unlocked marker file with the exact
 * marker bytes; active staging holds the marker flock, and anything foreign or
 * ambiguous is left untouched.
 */
async function reclaimStalePathGuardStaging(directory: string, path: string, lib: Libc): Promise<void> {
	const prefix = pathGuardStagingPrefix(path);
	let names: string[];
	try {
		names = await readdir(directory);
	} catch {
		return;
	}
	for (const name of names) {
		if (!name.startsWith(prefix)) continue;
		const candidate = join(directory, name);
		let handle: FileHandle | undefined;
		try {
			const info = await lstat(candidate);
			if (!info.isDirectory() || info.isSymbolicLink()) continue;
			const entries = await readdir(candidate);
			if (entries.length !== 1 || entries[0] !== PATH_GUARD_MARKER_FILE) continue;
			const markerPath = join(candidate, PATH_GUARD_MARKER_FILE);
			handle = await openGuardMarker(markerPath, path, lib);
			if (handle === undefined) continue;
			if (!tryLock(handle, path, lib)) continue;
			if (!(await readGuardMarker(handle))) continue;
			const [opened, markerInfo, currentDirectory] = await Promise.all([
				handle.stat().catch(() => undefined),
				lstat(markerPath).catch(() => undefined),
				lstat(candidate).catch(() => undefined),
			]);
			if (
				!sameFileIdentity(opened, markerInfo) ||
				!sameFileIdentity(info, currentDirectory) ||
				!currentDirectory?.isDirectory() ||
				currentDirectory.isSymbolicLink()
			)
				continue;
			const after = await readdir(candidate).catch(() => undefined);
			if (after === undefined || after.length !== 1 || after[0] !== PATH_GUARD_MARKER_FILE) continue;
			await closeAndUnlinkOwnedPath(handle, markerPath);
			handle = undefined;
			const emptyDirectory = await lstat(candidate).catch(() => undefined);
			if (emptyDirectory?.isDirectory() && sameFileIdentity(info, emptyDirectory))
				await rmdir(candidate).catch(() => undefined);
		} catch {
			// Leave unreadable or racing entries untouched; cleanup is best-effort only.
		} finally {
			if (handle !== undefined) await handle.close().catch(() => undefined);
		}
	}
}

function renameNoReplace(
	rename: RenameNoReplace,
	lib: Libc,
	from: string,
	to: string,
	path: string,
): "renamed" | "exists" {
	if (rename(from, to) === 0) return "renamed";
	const errno = lib.errno();
	if (errno === EEXIST) return "exists";
	if (errno === ENOSYS) throw new LeaseError("lease_unsupported", path, "rename", "symbol_unavailable");
	throw new LeaseError("lease_failed", path, "rename", errno);
}

function pathGuardHandle(
	handle: FileHandle,
	path: string,
	directory: { readonly dev: number | bigint; readonly ino: number | bigint },
	onPhase?: PathGuardPhaseHook,
): PathGuard {
	const markerPath = join(path, PATH_GUARD_MARKER_FILE);
	heldHandles.add(handle);
	let released = false;
	const release = async () => {
		if (released) return;
		released = true;
		heldHandles.delete(handle);
		try {
			const [opened, currentMarker, currentDirectory] = await Promise.all([
				handle.stat().catch(() => undefined),
				lstat(markerPath).catch(() => undefined),
				lstat(path).catch(() => undefined),
			]);
			if (
				!currentDirectory?.isDirectory() ||
				!sameFileIdentity(directory, currentDirectory) ||
				!currentMarker?.isFile() ||
				!sameFileIdentity(opened, currentMarker)
			)
				return;
			const entries = await readdir(path).catch(() => undefined);
			if (entries === undefined || entries.length !== 1 || entries[0] !== PATH_GUARD_MARKER_FILE) return;
			await onPhase?.("release-before-rename");
			const tombstone = join(dirname(path), `.${basename(path)}.gajae-guard-released-${crypto.randomUUID()}`);
			try {
				await rename(path, tombstone);
			} catch {
				return;
			}
			const moved = await lstat(tombstone).catch(() => undefined);
			if (!moved?.isDirectory() || !sameFileIdentity(directory, moved)) {
				try {
					await lstat(path);
				} catch {
					await rename(tombstone, path).catch(() => undefined);
				}
				return;
			}
			await onPhase?.("release-after-rename");
			const movedMarkerPath = join(tombstone, PATH_GUARD_MARKER_FILE);
			const movedMarker = await lstat(movedMarkerPath).catch(() => undefined);
			if (movedMarker?.isFile() && sameFileIdentity(opened, movedMarker))
				await unlink(movedMarkerPath).catch(() => undefined);
			await rmdir(tombstone).catch(() => undefined);
		} finally {
			await handle.close();
		}
	};
	return { path, release, [Symbol.asyncDispose]: release };
}

/**
 * Transient kernel-flock guard for an arbitrary path (for example a Git
 * `.lock` path). The complete guard directory (marker locked and synced) is
 * built in a private sibling staging directory and published at the native
 * path atomically with no-replace rename semantics, so a non-cooperating
 * writer that also relies on exclusive path existence observes contention and
 * a concurrent native lock cannot be overwritten. The native `.lock` pathname
 * never exists without its complete marker. Contenders serialize on the marker
 * file's kernel flock. An existing guard directory is only reclaimed when it
 * carries our complete marker and no process holds its flock; anything else is
 * left untouched and treated as locked. Release atomically renames the guard
 * directory away from the native pathname before deleting its marker, so an
 * interruption cannot strand a markerless directory at the lock path; it never
 * removes any other file.
 */
export async function acquirePathGuard(path: string, onPhase?: PathGuardPhaseHook): Promise<PathGuard | undefined> {
	const lib = loadLibc(path);
	const rename = loadRenameNoReplace(lib.platform);
	// Without atomic no-replace publication a guard cannot be published safely;
	// fail closed without touching the native lock path.
	if (rename === undefined) throw new LeaseError("lease_unsupported", path, "rename", "symbol_unavailable");
	const directory = dirname(path);
	try {
		await mkdir(directory, { recursive: true, mode: 0o700 });
	} catch (error) {
		throw new LeaseError("lease_failed", path, "mkdir", (error as NodeJS.ErrnoException).code ?? String(error));
	}
	await reclaimStalePathGuardStaging(directory, path, lib);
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
				return pathGuardHandle(existing, path, currentDirectory, onPhase);
			} catch (error) {
				await existing.close().catch(() => undefined);
				throw error;
			}
		}
		let stagingDir: string | undefined;
		let markerTempPath: string | undefined;
		let tempHandle: FileHandle | undefined;
		try {
			stagingDir = await mkdtemp(join(directory, pathGuardStagingPrefix(path)));
			const directoryInfo = await lstat(stagingDir);
			if (!directoryInfo.isDirectory() || directoryInfo.isSymbolicLink())
				throw new LeaseError("lease_failed", path, "lstat", "not_directory");
			markerTempPath = join(stagingDir, PATH_GUARD_MARKER_FILE);
			tempHandle = await openLeaseFile(markerTempPath, path, lib, "create");
			if (!tryLock(tempHandle, path, lib)) throw new LeaseError("lease_failed", path, "flock", "busy");
			await writeGuardMarker(tempHandle, path);
			await onPhase?.("publication-before-rename");
			const published = renameNoReplace(rename, lib, stagingDir, path, path);
			if (published === "exists") {
				await closeAndUnlinkOwnedPath(tempHandle, markerTempPath).catch(() => undefined);
				tempHandle = undefined;
				await rmdir(stagingDir).catch(() => undefined);
				stagingDir = undefined;
				continue;
			}
			const held = tempHandle;
			await onPhase?.("publication-after-rename");
			tempHandle = undefined;
			return pathGuardHandle(held, path, directoryInfo, onPhase);
		} catch (error) {
			if (tempHandle !== undefined && markerTempPath !== undefined)
				await closeAndUnlinkOwnedPath(tempHandle, markerTempPath).catch(() => undefined);
			else if (markerTempPath !== undefined) await unlink(markerTempPath).catch(() => undefined);
			if (stagingDir !== undefined) await rmdir(stagingDir).catch(() => undefined);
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

export interface ProcessOwnershipHandle {
	/** Signal the process pinned by this handle; never retargets a reused PID. */
	signal(signal: NodeJS.Signals): boolean;
	/** Close the underlying handle. Idempotent. */
	close(): void;
}

interface PidfdLibc {
	syscall(...args: number[]): bigint;
	close(fd: number): number;
}

let pidfdLibc: PidfdLibc | undefined | null;
const LINUX_PIDFD_OPEN: Partial<Record<NodeJS.Architecture, number>> = { x64: 434, arm64: 434 };
const LINUX_PIDFD_SEND_SIGNAL: Partial<Record<NodeJS.Architecture, number>> = { x64: 424, arm64: 424 };

function loadPidfdLibc(): PidfdLibc | undefined {
	if (process.platform !== "linux") return undefined;
	if (pidfdLibc !== undefined) return pidfdLibc ?? undefined;
	try {
		const library = dlopen("libc.so.6", {
			syscall: {
				args: [FFIType.i64, FFIType.i64, FFIType.i64, FFIType.i64, FFIType.i64],
				returns: FFIType.i64,
			},
			close: { args: [FFIType.i32], returns: FFIType.i32 },
		});
		pidfdLibc = {
			syscall: (...args: number[]) =>
				library.symbols.syscall(args[0] ?? 0, args[1] ?? 0, args[2] ?? 0, args[3] ?? 0, args[4] ?? 0),
			close: (fd: number) => library.symbols.close(fd),
		};
	} catch {
		pidfdLibc = null;
	}
	return pidfdLibc ?? undefined;
}

function signalNumber(signal: NodeJS.Signals): number | undefined {
	switch (signal) {
		case "SIGINT":
			return 2;
		case "SIGKILL":
			return 9;
		case "SIGTERM":
			return 15;
		default:
			return undefined;
	}
}

/**
 * Opens a kernel pidfd that pins this process identity so a later signal cannot
 * retarget a reused PID. Returns undefined when the platform cannot provide one.
 */
export function openProcessOwnershipHandle(pid: number): ProcessOwnershipHandle | undefined {
	if (!Number.isSafeInteger(pid) || pid <= 1) return undefined;
	const libc = loadPidfdLibc();
	const openSyscall = LINUX_PIDFD_OPEN[process.arch];
	const sendSyscall = LINUX_PIDFD_SEND_SIGNAL[process.arch];
	if (!libc || openSyscall === undefined || sendSyscall === undefined) return undefined;
	const fd = Number(libc.syscall(openSyscall, pid, 0, 0, 0, 0));
	if (!Number.isSafeInteger(fd) || fd < 0) return undefined;
	let closed = false;
	return {
		signal(signal) {
			if (closed) return false;
			const number = signalNumber(signal);
			if (number === undefined) return false;
			return Number(libc.syscall(sendSyscall, fd, number, 0, 0, 0)) === 0;
		},
		close() {
			if (closed) return;
			closed = true;
			libc.close(fd);
		},
	};
}
