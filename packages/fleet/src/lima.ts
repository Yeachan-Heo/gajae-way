import { randomUUID } from "node:crypto";
import { appendFile, readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { type KubeOwnershipStore, MemoryOwnership, type OwnedGajae } from "./kube";
import { withFileLock } from "./private-file";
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
const BUILD_KEY = "__base-build";
/** Building the base VM can take several minutes in another window. */
const BUILD_LOCK_ATTEMPTS = 60_000;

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
		readonly ownership: KubeOwnershipStore = new MemoryOwnership(),
		readonly lockPath?: string,
		readonly platform: NodeJS.Platform = process.platform,
	) {
		if (baseInstance.startsWith(PREFIX)) throw new Error(`base instance must not start with ${PREFIX}`);
	}

	/**
	 * The macOS app ships without Lima's external krunkit driver, but a user's
	 * `_config/default.yaml` can select it for every VM whose own config names no `vmType`.
	 * limactl then fails to load the VM before it applies `--vm-type`, so a VM made before the
	 * base was pinned gets the built-in driver in its config. Both drivers use raw disks.
	 * VMs that load are left alone: one made with qemu has a qcow2 disk, which vz refuses.
	 */
	async #replaceMissingDriver(target: string): Promise<void> {
		if (this.platform !== "darwin") return;
		const format = "{{.Dir}}{{range .Errors}}\n{{.}}{{end}}";
		const output = await mustRun(this.run, [this.limactl, "list", "--format", format, target]);
		if (!output.includes("vmType `krunkit` is not a registered driver")) return;
		const config = join(output.slice(0, output.indexOf("\n")), "lima.yaml");
		// Concurrent starts of one VM must not both append. The YAML root decides whether the
		// VM names its own driver: quoted keys and valid spacing are still `vmType`.
		await withFileLock(
			`${config}.lock`,
			async () => {
				let root: unknown;
				try {
					root = Bun.YAML.parse(await readFile(config, "utf8"));
				} catch {
					return;
				}
				if (typeof root !== "object" || root === null || Array.isArray(root)) return;
				if (Object.hasOwn(root, "vmType")) return;
				await appendFile(config, "\nvmType: vz\n");
			},
			"the Lima VM config is being updated by another process",
		);
	}

	async list(): Promise<readonly Gajae[]> {
		// One JSON object per line; no output at all when there are no instances.
		const output = await mustRun(this.run, [this.limactl, "list", "--format", "json"]);
		const gajaes: Gajae[] = [];
		for (const line of output.split("\n")) {
			if (!line.trim()) continue;
			const { name, status } = JSON.parse(line) as { name: string; status: string };
			if (!name.startsWith(PREFIX)) continue;
			const short = name.slice(PREFIX.length);
			if (!(await this.ownership.get(short))) continue;
			gajaes.push({ name: short, state: STATES[status] ?? "broken" });
		}
		return gajaes;
	}

	/**
	 * Builds the base VM when it does not exist yet. It is built under a unique
	 * staging name and renamed last, so an interrupted build is never mistaken
	 * for a usable base. Only a staging VM recorded as app-owned is cleaned up.
	 */
	prepare(): Promise<void> {
		this.#preparing ??= this.#prepareBase().finally(() => {
			this.#preparing = undefined;
		});
		return this.#preparing;
	}

	async #prepareBase(): Promise<void> {
		if (this.lockPath === undefined) return this.#buildBase();
		await withFileLock(
			this.lockPath,
			() => this.#buildBase(),
			"the Lima base is being prepared by another process",
			BUILD_LOCK_ATTEMPTS,
		);
	}

	async #buildBase(): Promise<void> {
		const names = await this.#names();
		if (names.includes(this.baseInstance)) return;
		const prefix = `${this.baseInstance}-building-`;
		const previous = await this.ownership.get(BUILD_KEY);
		if (previous) {
			const previousName = previous.attempt;
			if (previousName.startsWith(prefix)) {
				if (names.includes(previousName)) await mustRun(this.run, [this.limactl, "delete", "--force", previousName]);
				await this.#clearBuild(previousName);
			} else if (names.includes(previousName)) {
				throw new Error(`refusing to remove unrecognized Lima instance: ${previousName}`);
			} else {
				await this.#clearBuild(previousName);
			}
		}
		const building = `${prefix}${randomUUID()}`;
		if (names.includes(building)) throw new Error(`refusing to remove existing Lima instance: ${building}`);
		// Recorded before the VM can exist, so a failed or interrupted start is still cleaned up.
		let claimed = false;
		await this.ownership.update(BUILD_KEY, (current) => {
			if (current !== undefined) return current;
			claimed = true;
			return { attempt: building };
		});
		if (!claimed) throw new Error("another Lima base build is already recorded");
		try {
			await mustRun(this.run, [
				this.limactl,
				"start",
				"--tty=false",
				// Built into limactl, whatever driver the user's Lima defaults select.
				...(this.platform === "darwin" ? ["--vm-type=vz"] : []),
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
			await this.#clearBuild(building);
		} catch (error) {
			await this.#cleanupBuild(building);
			throw error;
		}
	}

	async #cleanupBuild(building: string): Promise<void> {
		const record = await this.ownership.get(BUILD_KEY);
		if (record?.attempt !== building) return;
		await mustRun(this.run, [this.limactl, "delete", "--force", building])
			.then(() => this.#clearBuild(building))
			.catch(() => undefined);
	}

	async #clearBuild(attempt: string): Promise<void> {
		await this.ownership.update(BUILD_KEY, (current) => (current?.attempt === attempt ? undefined : current));
	}

	async #names(): Promise<readonly string[]> {
		const output = await mustRun(this.run, [this.limactl, "list", "--format", "{{.Name}}"]);
		return output.split("\n").filter((line) => line.trim());
	}

	async create(name: string, size: GajaeSize): Promise<string | undefined> {
		await this.prepare();
		const target = instance(name);
		const names = await this.#names();
		if (names.includes(target)) throw new Error(`${name} already exists`);
		const attempt = randomUUID();
		await this.ownership.set(name, { attempt });
		try {
			await this.#replaceMissingDriver(this.baseInstance);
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
		} catch (error) {
			// The name was free just before, so a VM that is there now is the partial clone:
			// keep it listed and deletable. An unreadable list keeps the record as well.
			const left = await this.#names().catch(() => undefined);
			if (left !== undefined && !left.includes(target))
				await this.ownership.update(name, (current) => (current?.attempt === attempt ? undefined : current));
			throw error;
		}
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
		await this.#requireOwned(name);
	}

	async start(name: string): Promise<void> {
		await this.#requireOwned(name);
		await this.#replaceMissingDriver(instance(name));
		await mustRun(this.run, [this.limactl, "start", "--tty=false", instance(name)]);
	}

	async stop(name: string): Promise<void> {
		await this.#requireOwned(name);
		await mustRun(this.run, [this.limactl, "stop", instance(name)]);
	}

	async delete(name: string, identity?: string): Promise<void> {
		assertGajaeName(name);
		// Visitors cannot prove which VM owns this name, so identity-scoped retry
		// removal is refused; the confirmed flow deletes by name.
		if (identity !== undefined) throw new IdentityMismatchError(`${name} cannot be verified by this runtime`);
		const record = await this.#requireOwned(name);
		// --force also stops a running or broken VM.
		await mustRun(this.run, [this.limactl, "delete", "--force", instance(name)]);
		await this.ownership.update(name, (current) => (current?.attempt === record.attempt ? undefined : current));
	}

	exec(name: string, command: readonly string[], stdin?: string): Promise<CommandResult> {
		return this.#requireOwned(name).then(() => this.run(this.hostCommand(name, command), stdin));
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

	async #requireOwned(name: string): Promise<OwnedGajae> {
		assertGajaeName(name);
		const record = await this.ownership.get(name);
		if (!record) throw new Error(`${name} is not owned by this fleet`);
		return record;
	}
}
