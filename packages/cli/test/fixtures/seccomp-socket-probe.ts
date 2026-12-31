import { dlopen, FFIType, ptr, read } from "bun:ffi";
import { writeFile } from "node:fs/promises";

const [mode, errnoName, socketPath, resultPath] = process.argv.slice(2);
if (
	(mode !== "connect" && mode !== "socket") ||
	(errnoName !== "EPERM" && errnoName !== "EACCES") ||
	!socketPath ||
	!resultPath
) {
	throw new Error("usage: seccomp-socket-probe <connect|socket> <EPERM|EACCES> <socket-path> <result-path>");
}
const ERRNO_NUMBERS: Record<"EPERM" | "EACCES", number> = { EPERM: 1, EACCES: 13 };
const home = process.env.GAJAEWAY_HOME;
if (!home) throw new Error("GAJAEWAY_HOME is required");

const SYSCALLS: Partial<Record<NodeJS.Architecture, { connect: number; socket: number }>> = {
	x64: { connect: 42, socket: 41 },
	arm64: { connect: 203, socket: 198 },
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
const SECCOMP_RET_ERRNO_DENIAL = 0x00050000 | ERRNO_NUMBERS[errnoName];
const SECCOMP_RET_ALLOW = 0x7fff0000;

const program =
	mode === "connect"
		? Buffer.concat([
				instruction(BPF_LD_W_ABS, 0, 0, 0),
				instruction(BPF_JMP_JEQ_K, 0, 1, syscalls.connect),
				instruction(BPF_RET_K, 0, 0, SECCOMP_RET_ERRNO_DENIAL),
				instruction(BPF_RET_K, 0, 0, SECCOMP_RET_ALLOW),
			])
		: Buffer.concat([
				instruction(BPF_LD_W_ABS, 0, 0, 0),
				instruction(BPF_JMP_JEQ_K, 0, 3, syscalls.socket),
				instruction(BPF_LD_W_ABS, 0, 0, 16),
				instruction(BPF_JMP_JEQ_K, 0, 1, 1),
				instruction(BPF_RET_K, 0, 0, SECCOMP_RET_ERRNO_DENIAL),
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

const { gatewaySocketAcceptsConnections, probeGatewayStatus, readGatewayStatus } = await import(
	"../../src/gateway-status"
);
const { main } = await import("../../src/main");

const result: {
	mode: string;
	errnoName: string;
	readError: string | null;
	readLifecycle: string | null;
	accepts: boolean | null;
	acceptsError: string | null;
	probe: { outcome: string; error: string | null; lifecycle: string | null };
} = {
	mode,
	errnoName,
	readError: null,
	readLifecycle: null,
	accepts: null,
	acceptsError: null,
	probe: { outcome: "failed", error: null, lifecycle: null },
};
try {
	result.readLifecycle = (await readGatewayStatus(socketPath, home)).lifecycle ?? null;
} catch (error) {
	result.readError = error instanceof Error ? error.message : String(error);
}
const probe = await probeGatewayStatus(socketPath, home, 100);
result.probe = {
	outcome: probe.outcome,
	error: probe.error ?? null,
	lifecycle: probe.status?.lifecycle ?? null,
};
try {
	result.accepts = await gatewaySocketAcceptsConnections(socketPath);
} catch (error) {
	result.acceptsError = error instanceof Error ? error.message : String(error);
}
await writeFile(resultPath, JSON.stringify(result));

await main(["--socket", socketPath, "status"]);
