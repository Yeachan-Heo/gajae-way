import { randomUUID } from "node:crypto";
import { type FileHandle, open, readFile, rename, stat, unlink, writeFile } from "node:fs/promises";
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
const BASE_KEY = "__base";
/** Written into the base instance directory by the build that created it. */
const BASE_MARKER = "gajae-base";
/** Known disk formats that vz refuses (raw and Apple sparse images are supported). */
const NON_VZ_DISK_MAGICS = [
	Buffer.from("QFI\xfb", "latin1"),
	Buffer.from("# Disk DescriptorFile"),
	Buffer.from("KDMV"),
	Buffer.from("COWD"),
	Buffer.from("vhdxfile"),
	Buffer.from("conectix"),
	Buffer.from("WithoutFreeSpace"),
	Buffer.from("WithouFreSpacExt"),
];
const ASIF_DISK_MAGIC = Buffer.from("shdw");
/** Building the base VM can take several minutes in another window. */
const BUILD_LOCK_ATTEMPTS = 60_000;

const STATES: Readonly<Record<string, GajaeState>> = { Running: "running", Stopped: "stopped" };

function instance(name: string): string {
	assertGajaeName(name);
	return `${PREFIX}${name}`;
}

function isVzCompatibleDiskSector(sector: Buffer): boolean {
	if (sector.length >= ASIF_DISK_MAGIC.length && sector.subarray(0, ASIF_DISK_MAGIC.length).equals(ASIF_DISK_MAGIC))
		return true;
	// VDI stores its magic at offset 0x40.
	if (sector.length >= 0x44 && sector.readUInt32LE(0x40) === 0xbeda107f) return false;
	return !NON_VZ_DISK_MAGICS.some(
		(magic) => sector.length >= magic.length && sector.subarray(0, magic.length).equals(magic),
	);
}

function appendDriver(text: string, driver: string): string {
	const separator = text.length === 0 || text.endsWith("\n") ? "" : "\n";
	return `${text}${separator}vmType: ${driver}\n`;
}

/** Replaces a root `vmType: null` entry without creating a duplicate mapping key. */
function withDriver(text: string, root: Readonly<Record<string, unknown>>, driver: string): string {
	if (!Object.hasOwn(root, "vmType")) return appendDriver(text, driver);
	const lines = text.split("\n");
	const key = /^(?:vmType|"vmType"|'vmType')[ \t]*:[ \t]*(?:null|~)?[ \t]*(?<comment>#[^\r\n]*)?(?<cr>\r?)$/;
	for (let index = 0; index < lines.length; index++) {
		const match = key.exec(lines[index] ?? "");
		if (!match) continue;
		const comment = match.groups?.comment;
		lines[index] = `vmType: ${driver}${comment === undefined ? "" : ` ${comment}`}${match.groups?.cr ?? ""}`;
		return lines.join("\n");
	}
	const serialized = Bun.YAML.stringify({ ...root, vmType: driver }, null, "\t");
	return serialized.endsWith("\n") ? serialized : `${serialized}\n`;
}

/** Stages the complete new contents next to the target and replaces it atomically. */
async function replaceFileAtomically(path: string, content: string): Promise<void> {
	const info = await stat(path);
	const staged = `${path}.${randomUUID()}.tmp`;
	try {
		await writeFile(staged, content, { mode: info.mode & 0o777 });
		await rename(staged, path);
	} catch (error) {
		await unlink(staged).catch(() => undefined);
		throw error;
	}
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
	 * base was pinned gets a built-in driver in its config. A VM that still loads is left alone,
	 * because one made with qemu has a qcow2 disk, which vz refuses. A VM whose config is
	 * broken by the missing default is only switched to vz when its disk is vz-compatible;
	 * an incompatible disk keeps the qemu driver that can read it.
	 */
	async #replaceMissingDriver(target: string, requireBaseOwnership = false): Promise<void> {
		if (this.platform !== "darwin") return;
		const format = "{{.Dir}}{{range .Errors}}\n{{.}}{{end}}";
		const output = await mustRun(this.run, [this.limactl, "list", "--format", format, target]);
		if (!output.includes("vmType `krunkit` is not a registered driver")) return;
		const dir = output.split("\n", 1)[0] ?? "";
		if (!dir) return;
		const config = join(dir, "lima.yaml");
		if (requireBaseOwnership && !(await this.#baseOwned(dir))) return;
		// Concurrent starts of one VM must not both replace the file. The YAML root decides
		// whether the VM names its own driver: quoted keys and valid spacing are still `vmType`,
		// while an explicit null inherits the broken global default.
		await withFileLock(
			`${config}.lock`,
			async () => {
				const document = await readFile(config, "utf8")
					.then((text) => ({ text, root: Bun.YAML.parse(text) }))
					.catch(() => undefined);
				if (!document) return;
				const { text, root } = document;
				if (typeof root !== "object" || root === null || Array.isArray(root)) return;
				const parsed = root as Record<string, unknown>;
				if (Object.hasOwn(parsed, "vmType") && parsed.vmType !== null) return;
				const driver = await this.#driverFor(dir);
				if (driver === undefined) return;
				const updated = withDriver(text, parsed, driver);
				if (updated !== text) await replaceFileAtomically(config, updated);
			},
			"the Lima VM config is being updated by another process",
		);
	}

	/** Positive provenance: this Fleet build created the base and its marker still matches. */
	async #baseOwned(dir: string): Promise<boolean> {
		const record = await this.ownership.get(BASE_KEY);
		if (!record) return false;
		try {
			const marker = await readFile(join(dir, BASE_MARKER), "utf8");
			return marker === record.attempt;
		} catch {
			return false;
		}
	}

	/** vz accepts raw and ASIF disks; qemu reads the qcow2 disk of a VM made under qemu. */
	async #driverFor(dir: string): Promise<"vz" | "qemu" | undefined> {
		let path: string | undefined;
		for (const name of ["disk", "diffdisk"]) {
			const candidate = join(dir, name);
			try {
				await stat(candidate);
				path = candidate;
				break;
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== "ENOENT") return undefined;
			}
		}
		// A VM that never created its disk yet will create one matching the chosen driver.
		if (path === undefined) return "vz";
		let handle: FileHandle | undefined;
		try {
			handle = await open(path, "r");
			const buffer = Buffer.alloc(512);
			const { bytesRead } = await handle.read(buffer, 0, buffer.length, 0);
			return isVzCompatibleDiskSector(buffer.subarray(0, bytesRead)) ? "vz" : "qemu";
		} catch {
			return undefined;
		} finally {
			await handle?.close().catch(() => undefined);
		}
	}

	async #instanceDir(name: string): Promise<string> {
		const output = await mustRun(this.run, [this.limactl, "list", "--format", "{{.Dir}}", name]);
		const dir = output.split("\n", 1)[0]?.trim() ?? "";
		if (!dir) throw new Error(`could not locate Lima instance ${name}`);
		return dir;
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
			// Provenance is written before the rename commits the base name.
			const stagingDir = await this.#instanceDir(building);
			await writeFile(join(stagingDir, BASE_MARKER), building, { mode: 0o600 });
			await this.ownership.update(BASE_KEY, () => ({ attempt: building }));
			try {
				await mustRun(this.run, [this.limactl, "rename", "--tty=false", building, this.baseInstance]);
			} catch (error) {
				await this.ownership.update(BASE_KEY, (current) => (current?.attempt === building ? undefined : current));
				throw error;
			}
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
			await this.#replaceMissingDriver(this.baseInstance, true);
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
