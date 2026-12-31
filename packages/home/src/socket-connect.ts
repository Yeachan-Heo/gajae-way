import { dlopen, FFIType, type Pointer, ptr, read } from "bun:ffi";

/**
 * Direct libc connect(2) probe for Unix domain sockets. Bun reports a seccomp
 * EPERM/EACCES on connect(2) or socket(AF_UNIX) as ECONNREFUSED, so a raw
 * syscall is the only way to recover the real errno on supported platforms.
 */

const AF_UNIX = 1;
const SOCK_STREAM = 1;
/** Linux socket(2) SOCK_NONBLOCK flag; Darwin's value differs. */
const SOCK_NONBLOCK = 0x800;

interface Platform {
	readonly library: string;
	readonly errnoSymbol: "__error" | "__errno_location";
	readonly socketType: number;
	/** Darwin sockaddr_un starts with sun_len and sun_family bytes instead of a u16 family. */
	readonly hasSunLen: boolean;
	readonly maxPathBytes: number;
	readonly errnoCodes: Readonly<Record<number, string>>;
}

const PLATFORMS: Partial<Record<NodeJS.Platform, Platform>> = {
	darwin: {
		library: "/usr/lib/libSystem.B.dylib",
		errnoSymbol: "__error",
		socketType: SOCK_STREAM,
		hasSunLen: true,
		maxPathBytes: 104,
		errnoCodes: { 1: "EPERM", 2: "ENOENT", 13: "EACCES", 35: "EAGAIN", 61: "ECONNREFUSED", 63: "ENAMETOOLONG" },
	},
	linux: {
		library: "libc.so.6",
		errnoSymbol: "__errno_location",
		// A blocking connect(2) to a Unix listener with a full backlog sleeps inside FFI
		// and freezes the event loop; SOCK_NONBLOCK makes the kernel return EAGAIN.
		socketType: SOCK_STREAM | SOCK_NONBLOCK,
		hasSunLen: false,
		maxPathBytes: 108,
		errnoCodes: { 1: "EPERM", 2: "ENOENT", 11: "EAGAIN", 13: "EACCES", 36: "ENAMETOOLONG", 111: "ECONNREFUSED" },
	},
};

interface Libc {
	readonly platform: Platform;
	socket(domain: number, type: number, protocol: number): number;
	connect(fd: number, address: Pointer, length: number): number;
	close(fd: number): number;
	errno(): number;
}

let libc: Libc | undefined | null;

function loadLibc(): Libc | undefined {
	if (libc !== undefined) return libc ?? undefined;
	const platform = PLATFORMS[process.platform];
	if (!platform) {
		libc = null;
		return undefined;
	}
	try {
		const symbols = {
			socket: { args: [FFIType.i32, FFIType.i32, FFIType.i32], returns: FFIType.i32 },
			connect: { args: [FFIType.i32, FFIType.ptr, FFIType.u32], returns: FFIType.i32 },
			close: { args: [FFIType.i32], returns: FFIType.i32 },
			[platform.errnoSymbol]: { args: [], returns: FFIType.ptr },
		} as const;
		const library = dlopen(platform.library, symbols);
		const errnoLocation = library.symbols[platform.errnoSymbol] as unknown as () => number;
		libc = {
			platform,
			socket: (domain, type, protocol) => library.symbols.socket(domain, type, protocol),
			connect: (fd, address, length) => library.symbols.connect(fd, address, length),
			close: (fd) => library.symbols.close(fd),
			errno: () => read.i32(errnoLocation() as never, 0),
		};
	} catch {
		libc = null;
	}
	return libc ?? undefined;
}

export type UnixSocketConnectProbe =
	| { readonly connected: true }
	| { readonly connected: false; readonly errno: number; readonly code: string | undefined };

/**
 * Connects a stream Unix socket with libc directly and returns the kernel
 * errno on failure. Returns undefined when the platform, path length, or FFI
 * loading cannot support the probe; callers keep their existing error path.
 */
export function probeUnixSocketConnect(socketPath: string): UnixSocketConnectProbe | undefined {
	const lib = loadLibc();
	if (!lib) return undefined;
	const pathBytes = Buffer.from(socketPath);
	if (pathBytes.length === 0 || pathBytes.length >= lib.platform.maxPathBytes) return undefined;
	const addressLength = 2 + pathBytes.length + 1;
	const address = Buffer.alloc(addressLength);
	if (lib.platform.hasSunLen) {
		address.writeUInt8(addressLength, 0);
		address.writeUInt8(AF_UNIX, 1);
	} else {
		address.writeUInt16LE(AF_UNIX, 0);
	}
	pathBytes.copy(address, 2);
	const fd = lib.socket(AF_UNIX, lib.platform.socketType, 0);
	if (fd < 0) {
		const errno = lib.errno();
		return { connected: false, errno, code: lib.platform.errnoCodes[errno] };
	}
	try {
		if (lib.connect(fd, ptr(address), addressLength) === 0) return { connected: true };
		const errno = lib.errno();
		return { connected: false, errno, code: lib.platform.errnoCodes[errno] };
	} finally {
		lib.close(fd);
	}
}
