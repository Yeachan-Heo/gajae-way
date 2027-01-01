import provisionScript from "./provision.sh" with { type: "text" };
import {
	assertGajaeName,
	type CommandResult,
	type CommandRunner,
	discardFailed,
	type Gajae,
	type GajaeRuntime,
	type GajaeSize,
	type GajaeState,
	IdentityMismatchError,
	mustRun,
	runCommand,
} from "./runtime";

/** Marks the Lima instances this app owns; the user's other VMs are never listed or touched. */
const PREFIX = "gajae-";

const STATES: Readonly<Record<string, GajaeState>> = { Running: "running", Stopped: "stopped" };

function instance(name: string): string {
	assertGajaeName(name);
	return `${PREFIX}${name}`;
}

/** Local runtime: each gajae is a Lima VM cloned from a stopped, already provisioned base VM. */
export class LimaRuntime implements GajaeRuntime {
	#preparing: Promise<void> | undefined;

	constructor(
		readonly baseInstance: string,
		readonly run: CommandRunner = runCommand,
		readonly limactl = "limactl",
	) {
		if (baseInstance.startsWith(PREFIX)) throw new Error(`base instance must not start with ${PREFIX}`);
	}

	async list(): Promise<readonly Gajae[]> {
		// One JSON object per line; no output at all when there are no instances.
		const output = await mustRun(this.run, [this.limactl, "list", "--format", "json"]);
		return output
			.split("\n")
			.filter((line) => line.trim())
			.map((line) => JSON.parse(line) as { name: string; status: string })
			.filter(({ name }) => name.startsWith(PREFIX))
			.map(({ name, status }) => ({ name: name.slice(PREFIX.length), state: STATES[status] ?? "broken" }));
	}

	/**
	 * Builds the base VM when it does not exist yet. It is built under another name
	 * and renamed last, so an interrupted build is never mistaken for a usable base.
	 * Concurrent callers share one in-flight build instead of discarding each other.
	 */
	prepare(): Promise<void> {
		this.#preparing ??= this.#buildBase().finally(() => {
			this.#preparing = undefined;
		});
		return this.#preparing;
	}

	async #buildBase(): Promise<void> {
		const output = await mustRun(this.run, [this.limactl, "list", "--format", "{{.Name}}"]);
		if (output.split("\n").includes(this.baseInstance)) return;
		const building = `${this.baseInstance}-building`;
		const discard = () => mustRun(this.run, [this.limactl, "delete", "--force", building]);
		if (output.split("\n").includes(building)) await discard();
		try {
			await mustRun(this.run, [
				this.limactl,
				"start",
				"--tty=false",
				`--name=${building}`,
				"--cpus=2",
				"--memory=4",
				"--disk=20",
				"--containerd=none",
				"--mount-none",
				"template:ubuntu-24.04",
			]);
			await mustRun(this.run, [this.limactl, "shell", "--workdir=/", building, "--", "sh", "-s"], provisionScript);
			await mustRun(this.run, [this.limactl, "stop", building]);
			await mustRun(this.run, [this.limactl, "rename", "--tty=false", building, this.baseInstance]);
		} catch (error) {
			await discard().catch(() => undefined);
			throw error;
		}
	}

	async create(name: string, size: GajaeSize): Promise<string | undefined> {
		await this.prepare();
		const target = instance(name);
		await mustRun(this.run, [
			this.limactl,
			"clone",
			"--tty=false",
			`--cpus=${size.cpus}`,
			`--memory=${size.memoryGiB}`,
			`--disk=${size.diskGiB}`,
			// The VM is the isolation boundary, so nothing from the host is mounted.
			"--mount-none",
			this.baseInstance,
			target,
		]);
		try {
			await this.start(name);
		} catch (error) {
			throw await discardFailed(this, name, error as Error);
		}
		// Lima VMs have no cheap identity independent of their name; retry cleanup
		// stays behind the ordinary confirmed delete flow.
		return undefined;
	}

	async verify(name: string): Promise<void> {
		assertGajaeName(name);
	}

	async start(name: string): Promise<void> {
		await mustRun(this.run, [this.limactl, "start", "--tty=false", instance(name)]);
	}

	async stop(name: string): Promise<void> {
		await mustRun(this.run, [this.limactl, "stop", instance(name)]);
	}

	async delete(name: string, identity?: string): Promise<void> {
		// Visitors cannot prove which VM owns this name, so identity-scoped retry
		// removal is refused; the confirmed flow deletes by name.
		if (identity !== undefined) throw new IdentityMismatchError(`${name} cannot be verified by this runtime`);
		// --force also stops a running or broken VM.
		await mustRun(this.run, [this.limactl, "delete", "--force", instance(name)]);
	}

	exec(name: string, command: readonly string[], stdin?: string): Promise<CommandResult> {
		return this.run(this.hostCommand(name, command), stdin);
	}

	hostCommand(name: string, command: readonly string[]): readonly string[] {
		return [this.limactl, "shell", "--workdir=/", instance(name), "--", ...command];
	}
}
