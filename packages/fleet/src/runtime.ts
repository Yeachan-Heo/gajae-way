/** `starting` covers everything between "asked to run" and "can execute commands". */
export type GajaeState = "running" | "starting" | "stopped" | "broken";

export interface Gajae {
	readonly name: string;
	readonly state: GajaeState;
	/** Stable creation identity, when the runtime can prove which machine this is. */
	readonly identity?: string;
}

export interface GajaeSize {
	readonly cpus: number;
	readonly memoryGiB: number;
	readonly diskGiB: number;
}

export interface CommandResult {
	readonly exitCode: number;
	readonly stdout: string;
	readonly stderr: string;
}

export type CommandRunner = (command: readonly string[], stdin?: string) => Promise<CommandResult>;

/** One gajae is one isolated machine: a VM locally, a pod on Kubernetes. */
export interface GajaeRuntime {
	list(): Promise<readonly Gajae[]>;
	/**
	 * Creates and starts the machine, returning its stable creation identity when
	 * the runtime can establish one. A rejection means this call left nothing it
	 * made behind, or says so; a machine that already had the name is never touched.
	 */
	create(name: string, size: GajaeSize): Promise<string | undefined>;
	/** Refuses to run unless this runtime can prove it owns the machine. */
	verify(name: string): Promise<void>;
	start(name: string): Promise<void>;
	stop(name: string): Promise<void>;
	/**
	 * Destroys the machine and everything stored on it. When `identity` is given,
	 * only that exact creation is deleted; a replacement with the same name is
	 * refused with `IdentityMismatchError`.
	 */
	delete(name: string, identity?: string): Promise<void>;
	/** Runs a command as the gajae's own user. Secrets go through `stdin`, never argv. */
	exec(name: string, command: readonly string[], stdin?: string): Promise<CommandResult>;
	/** The host command that `exec` runs, for callers that stream its output. Stdin is connected. */
	hostCommand(name: string, command: readonly string[]): readonly string[];
}

/** Thrown when a failed issue left a machine behind because deleting it also failed. */
export class LeftoverGajaeError extends Error {
	constructor(
		message: string,
		readonly identity?: string,
	) {
		super(message);
	}
}

/** Thrown when a machine with the expected name is not the creation we recorded. */
export class IdentityMismatchError extends Error {}

/** Deletes a machine this process just made. The returned error also tells when that failed. */
export async function discardFailed(
	runtime: GajaeRuntime,
	name: string,
	cause: Error,
	identity?: string,
): Promise<Error> {
	try {
		await runtime.delete(name, identity);
		return cause;
	} catch (error) {
		return new LeftoverGajaeError(
			`${cause.message}\n${name} could not be removed and still exists: ${(error as Error).message}`,
			identity,
		);
	}
}

/** Valid as both a Lima instance suffix and a Kubernetes object name. */
const NAME = /^[a-z]([a-z0-9-]{0,28}[a-z0-9])?$/;

export function assertGajaeName(name: string): void {
	if (!NAME.test(name))
		throw new Error("name must be 1-30 lowercase letters, digits or hyphens, starting with a letter");
}

export const runCommand: CommandRunner = async (command, stdin) => {
	const child = Bun.spawn([...command], {
		stdin: stdin === undefined ? "ignore" : new TextEncoder().encode(stdin),
		stdout: "pipe",
		stderr: "pipe",
	});
	const [stdout, stderr, exitCode] = await Promise.all([
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
		child.exited,
	]);
	return { exitCode, stdout, stderr };
};

/** Runs a management command whose failure is an error. `stdin` is never part of the message. */
export async function mustRun(run: CommandRunner, command: readonly string[], stdin?: string): Promise<string> {
	const result = await run(command, stdin);
	if (result.exitCode !== 0) {
		const detail = result.stderr.trim().slice(-2000);
		throw new Error(`${command.slice(0, 2).join(" ")} exited ${result.exitCode}${detail ? `: ${detail}` : ""}`);
	}
	return result.stdout;
}
