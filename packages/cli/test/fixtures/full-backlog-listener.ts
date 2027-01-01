import { dlopen, FFIType, ptr, read } from "bun:ffi";
import { writeFileSync } from "node:fs";

const [socketPath, readyPath] = process.argv.slice(2);
if (!socketPath || !readyPath) throw new Error("usage: full-backlog-listener <socket-path> <ready-path>");
if (process.platform !== "linux") throw new Error("full-backlog-listener is Linux-only");

const AF_UNIX = 1;
const SOCK_STREAM = 1;
const SOCK_NONBLOCK = 0x800;
const EAGAIN = 11;

const library = dlopen("libc.so.6", {
	socket: { args: [FFIType.i32, FFIType.i32, FFIType.i32], returns: FFIType.i32 },
	bind: { args: [FFIType.i32, FFIType.ptr, FFIType.u32], returns: FFIType.i32 },
	listen: { args: [FFIType.i32, FFIType.i32], returns: FFIType.i32 },
	connect: { args: [FFIType.i32, FFIType.ptr, FFIType.u32], returns: FFIType.i32 },
	close: { args: [FFIType.i32], returns: FFIType.i32 },
	__errno_location: { args: [], returns: FFIType.ptr },
});
const errnoLocation = library.symbols.__errno_location as unknown as () => number;
const errno = () => read.i32(errnoLocation() as never, 0);

const pathBytes = Buffer.from(socketPath);
const address = Buffer.alloc(2 + pathBytes.length + 1);
address.writeUInt16LE(AF_UNIX, 0);
pathBytes.copy(address, 2);
const addressLength = address.length;

const listener = library.symbols.socket(AF_UNIX, SOCK_STREAM, 0);
if (listener < 0) throw new Error(`socket failed errno=${errno()}`);
if (library.symbols.bind(listener, ptr(address), addressLength) !== 0) throw new Error(`bind failed errno=${errno()}`);
if (library.symbols.listen(listener, 0) !== 0) throw new Error(`listen failed errno=${errno()}`);

const clients: number[] = [];
let full = false;
for (let attempt = 0; attempt < 4096; attempt++) {
	const client = library.symbols.socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0);
	if (client < 0) throw new Error(`client socket failed errno=${errno()}`);
	if (library.symbols.connect(client, ptr(address), addressLength) === 0) {
		clients.push(client);
		continue;
	}
	const code = errno();
	library.symbols.close(client);
	if (code === EAGAIN) {
		full = true;
		break;
	}
	throw new Error(`unexpected client connect errno=${code}`);
}
if (!full) throw new Error("listener backlog never filled");
writeFileSync(readyPath, `${clients.length}\n`);

// Hold the listener and queued clients open until the parent kills this child.
setInterval(() => {}, 60_000);
