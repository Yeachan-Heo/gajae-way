import { dlopen, FFIType, ptr } from "bun:ffi";

/**
 * Darwin direct child enumeration through libproc. Callers use this when the
 * bounded `ps` listing times out: a child that detached with setsid(2) or
 * setpgid(2) still names the command as its parent, so it can be found without
 * depending on another `ps` process.
 *
 * Returns undefined when the platform cannot load libproc or the lookup fails;
 * callers must treat that as unknown rather than as an empty child list.
 */

const DARWIN_LIBPROC_LIBRARIES = [
	"/usr/lib/libproc.dylib",
	"/usr/lib/system/libsystem_kernel.dylib",
	"/usr/lib/libSystem.B.dylib",
] as const;
const MAX_CHILDREN = 65_536;

interface Libproc {
	listChildPids(pid: number, buffer: Buffer, size: number): number;
}

let libproc: Libproc | undefined | null;

function loadLibproc(): Libproc | undefined {
	if (libproc !== undefined) return libproc ?? undefined;
	if (process.platform !== "darwin") {
		libproc = null;
		return undefined;
	}
	const symbols = {
		proc_listchildpids: { args: [FFIType.i32, FFIType.ptr, FFIType.i32], returns: FFIType.i32 },
	} as const;
	for (const candidate of DARWIN_LIBPROC_LIBRARIES) {
		try {
			const library = dlopen(candidate, symbols);
			libproc = {
				listChildPids: (pid, buffer, size) => library.symbols.proc_listchildpids(pid, ptr(buffer), size),
			};
			return libproc;
		} catch {
			/* Try the next candidate library. */
		}
	}
	libproc = null;
	return undefined;
}

/**
 * Direct child pids of `pid`, or undefined when libproc cannot answer.
 * `proc_listchildpids` reports the count of pids written, so a full buffer is
 * retried larger instead of truncating the list.
 */
export function listDarwinChildPids(pid: number): readonly number[] | undefined {
	const lib = loadLibproc();
	if (!lib) return undefined;
	let capacity = 64;
	for (;;) {
		const buffer = Buffer.alloc(capacity * 4);
		const count = lib.listChildPids(pid, buffer, buffer.byteLength);
		if (count < 0) return undefined;
		if (count === 0) {
			// libproc also reports a failed lookup as 0. launchd always has children,
			// so an empty answer for it means the lookup itself does not work here.
			const probe = Buffer.alloc(4);
			return lib.listChildPids(1, probe, probe.byteLength) > 0 ? [] : undefined;
		}
		if (count >= capacity) {
			if (capacity >= MAX_CHILDREN) return undefined;
			capacity = Math.min(capacity * 2, MAX_CHILDREN);
			continue;
		}
		const pids: number[] = [];
		for (let index = 0; index < count; index++) {
			const child = buffer.readInt32LE(index * 4);
			if (child > 0) pids.push(child);
		}
		return pids;
	}
}
