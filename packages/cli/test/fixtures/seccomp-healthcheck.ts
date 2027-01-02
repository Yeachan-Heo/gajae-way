import { dlopen, FFIType, ptr, read } from "bun:ffi";
import { writeFile } from "node:fs/promises";

const [mode, resultPath] = process.argv.slice(2);
if ((mode !== "run" && mode !== "dry-run") || !resultPath) {
	throw new Error("usage: seccomp-healthcheck <run|dry-run> <result-path>");
}
const home = process.env.GAJAEWAY_HOME;
if (!home) throw new Error("GAJAEWAY_HOME is required");

const SYSCALLS: Partial<Record<NodeJS.Architecture, { connect: number }>> = {
	x64: { connect: 42 },
	arm64: { connect: 203 },
};
const syscalls = SYSCALLS[process.arch];
if (!syscalls) throw new Error(`unsupported Linux architecture for seccomp test: ${process.arch}`);

function instruction(code: number, jt: number, jf: number, k: number): Buffer {
	const bytes = Buffer.alloc(8);
	bytes.writeUInt16LE(code, 0);
	bytes.writeUInt8(jt, 2);
	bytes.writeUInt8(jf, 3);
	bytes.writeUInt32LE(k, 4);
	return bytes;
}

const BPF_LD_W_ABS = 0x20;
const BPF_JMP_JEQ_K = 0x15;
const BPF_RET_K = 0x06;
const SECCOMP_RET_EPERM = 0x00050000 | 1;
const SECCOMP_RET_ALLOW = 0x7fff0000;

const program = Buffer.concat([
	instruction(BPF_LD_W_ABS, 0, 0, 0),
	instruction(BPF_JMP_JEQ_K, 0, 1, syscalls.connect),
	instruction(BPF_RET_K, 0, 0, SECCOMP_RET_EPERM),
	instruction(BPF_RET_K, 0, 0, SECCOMP_RET_ALLOW),
]);

const lib = dlopen("libc.so.6", {
	prctl: { args: [FFIType.i32, FFIType.i64, FFIType.ptr, FFIType.i64, FFIType.i64], returns: FFIType.i32 },
	__errno_location: { args: [], returns: FFIType.ptr },
});
const errnoLocation = lib.symbols.__errno_location as unknown as () => number;
const errno = () => read.i32(errnoLocation() as never, 0);
const fprog = Buffer.alloc(16);
fprog.writeUInt16LE(program.length / 8, 0);
fprog.writeBigUInt64LE(BigInt(ptr(program)), 8);
if (lib.symbols.prctl(38, 1, 0, 0, 0) !== 0) throw new Error(`PR_SET_NO_NEW_PRIVS failed errno=${errno()}`);
if (lib.symbols.prctl(22, 2, ptr(fprog), 0, 0) !== 0) throw new Error(`PR_SET_SECCOMP failed errno=${errno()}`);

const { main } = await import("../../src/main");
const args = ["healthcheck", "--timeout-ms", "100"];
if (mode === "dry-run") args.push("--dry-run");
await main(args);
await writeFile(resultPath, JSON.stringify({ mode, exitCode: process.exitCode ?? 0 }));
