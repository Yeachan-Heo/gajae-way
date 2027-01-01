import { homedir } from "node:os";
import { join } from "node:path";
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

	async create(name: string, size: GajaeSize): Promise<void> {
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
	}

	async start(name: string): Promise<void> {
		await mustRun(this.run, [this.limactl, "start", "--tty=false", instance(name)]);
	}

	async stop(name: string): Promise<void> {
		await mustRun(this.run, [this.limactl, "stop", instance(name)]);
	}

	async delete(name: string): Promise<void> {
		// --force also stops a running or broken VM.
		await mustRun(this.run, [this.limactl, "delete", "--force", instance(name)]);
	}

	exec(name: string, command: readonly string[], stdin?: string): Promise<CommandResult> {
		return this.run(this.hostCommand(name, command), stdin);
	}

	forwardCommand(name: string, guestSocket: string, hostSocket: string): readonly string[] {
		const target = instance(name);
		return [
			"ssh",
			`-F${join(process.env.LIMA_HOME ?? join(homedir(), ".lima"), target, "ssh.config")}`,
			// Lima's shared connection would outlive this command and keep the socket bound.
			"-oControlMaster=no",
			"-oControlPath=none",
			"-oExitOnForwardFailure=yes",
			"-oServerAliveInterval=15",
			"-N",
			`-R${guestSocket}:${hostSocket}`,
			`lima-${target}`,
		];
	}

	hostCommand(name: string, command: readonly string[]): readonly string[] {
		return [this.limactl, "shell", "--workdir=/", instance(name), "--", ...command];
	}
}
