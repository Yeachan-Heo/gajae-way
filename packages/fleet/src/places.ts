import { randomUUID } from "node:crypto";
import { version } from "../../cli/package.json";
import { Fleet } from "./fleet";
import { contextKubectl, type KubeOwnershipStore, KubeRuntime } from "./kube";
import { FileOwnership } from "./ownership";
import { readJson, withFileLock, writeJson } from "./private-file";
import { type CommandRunner, type GajaeRuntime, mustRun, runCommand } from "./runtime";
import setupServerScript from "./setup-server.sh" with { type: "text" };
import { assertSshTarget, hostKeyFailure, serverKubectl, sshCommand } from "./ssh";

/** Published by the release workflow for every tag. */
export const DEFAULT_IMAGE = `ghcr.io/yeachan-heo/gajae:${version}`;
const NAMESPACE = "gajaes";
const LOCAL = "local";

/** Somewhere gajaes can live besides this computer. */
export interface PlaceSpec {
	readonly kind: "kube" | "server";
	/** A kubeconfig context, or an ssh target. */
	readonly target: string;
	/** Replaces the published image, for clusters that pull from their own registry. */
	readonly image?: string;
}

interface StoredPlace extends PlaceSpec {
	readonly id: string;
}

export interface PlaceView {
	readonly id: string;
	readonly kind: "local" | PlaceSpec["kind"];
	readonly target?: string;
	readonly state: "ready" | "preparing" | "failed";
	readonly error?: string;
}

function isStored(value: unknown): value is StoredPlace {
	if (value === null || typeof value !== "object") return false;
	const place = value as Record<string, unknown>;
	return (
		typeof place.id === "string" &&
		typeof place.target === "string" &&
		(place.kind === "kube" || place.kind === "server") &&
		(place.image === undefined || typeof place.image === "string")
	);
}

function runtimeOf(spec: PlaceSpec, run: CommandRunner, ownership: KubeOwnershipStore): GajaeRuntime {
	const kubectl = spec.kind === "kube" ? contextKubectl(spec.target) : serverKubectl(spec.target);
	return new KubeRuntime({ kubectl, namespace: NAMESPACE, image: spec.image ?? DEFAULT_IMAGE, ownership }, run);
}

/** Makes a place able to hold gajaes: installs k3s on a server, creates the namespace on a cluster. */
async function preparePlace(spec: PlaceSpec, run: CommandRunner): Promise<void> {
	if (spec.kind === "server") {
		try {
			await mustRun(run, sshCommand(spec.target, ["sh", "-s", NAMESPACE]), setupServerScript);
		} catch (error) {
			const cause = error as Error;
			const untrusted = hostKeyFailure(spec.target, cause);
			if (untrusted) throw untrusted;
			if (!cause.message.includes("Permission denied")) throw error;
			throw new Error(`${spec.target} did not accept this computer's ssh key; run: ssh-copy-id ${spec.target}`);
		}
		return;
	}
	const kubectl = contextKubectl(spec.target);
	if ((await run(kubectl(["get", "namespace", NAMESPACE]))).exitCode === 0) return;
	await mustRun(run, kubectl(["create", "namespace", NAMESPACE]));
}

/** The places this window manages: this computer, plus clusters and servers the user added. */
export class Places {
	readonly #fleets = new Map<string, Fleet>();
	readonly #pending = new Map<string, { readonly spec: PlaceSpec; readonly error?: string }>();
	readonly #ownership: FileOwnership;
	readonly #lockPath: string;
	#queue: Promise<unknown> = Promise.resolve();

	constructor(
		readonly path: string,
		/** Absent on a computer that cannot run VMs. */
		local: GajaeRuntime | undefined,
		readonly run: CommandRunner = runCommand,
	) {
		this.#ownership = new FileOwnership(path);
		this.#lockPath = `${path}.lock`;
		if (local) this.#fleets.set(LOCAL, new Fleet(local));
	}

	async list(): Promise<readonly PlaceView[]> {
		const local: PlaceView[] = this.#fleets.has(LOCAL) ? [{ id: LOCAL, kind: "local", state: "ready" }] : [];
		const stored = (await this.#stored()).map(
			({ id, kind, target }): PlaceView => ({ id, kind, target, state: "ready" }),
		);
		const pending = [...this.#pending].map(
			([id, { spec, error }]): PlaceView => ({
				id,
				kind: spec.kind,
				target: spec.target,
				...(error === undefined ? { state: "preparing" } : { state: "failed", error }),
			}),
		);
		return [...local, ...stored, ...pending];
	}

	async fleet(id: string): Promise<Fleet> {
		const known = this.#fleets.get(id);
		if (known) return known;
		const place = (await this.#stored()).find((candidate) => candidate.id === id);
		if (!place) throw new Error(`no such place: ${id}`);
		const fleet = new Fleet(runtimeOf(place, this.run, this.#ownership.forPlace(`${place.kind}:${place.target}`)));
		this.#fleets.set(id, fleet);
		return fleet;
	}

	/** Starts preparing a place; `list` reports how it went. Only a prepared place is saved. */
	async add(spec: PlaceSpec): Promise<void> {
		if (spec.kind === "server") assertSshTarget(spec.target);
		const same = (place: PlaceSpec) => place.kind === spec.kind && place.target === spec.target;
		const id = await this.#exclusive(async () => {
			if ((await this.#stored()).some(same)) throw new Error(`${spec.target} is already added`);
			for (const [pendingId, pending] of this.#pending) {
				if (!same(pending.spec)) continue;
				if (pending.error === undefined) throw new Error(`${spec.target} is already being prepared`);
				this.#pending.delete(pendingId);
			}
			const id = randomUUID();
			this.#pending.set(id, { spec });
			return id;
		});
		void (async () => {
			try {
				await preparePlace(spec, this.run);
				await this.#exclusive(async () => {
					await writeJson(this.path, [...(await this.#stored()), { id, ...spec }]);
					this.#pending.delete(id);
				});
			} catch (error) {
				this.#pending.set(id, { spec, error: (error as Error).message });
			}
		})();
	}

	/** Forgets a place. Its gajaes keep running and reappear when it is added again. */
	remove(id: string): Promise<void> {
		return this.#exclusive(async () => {
			const pending = this.#pending.get(id);
			if (pending) {
				if (pending.error === undefined) throw new Error(`${pending.spec.target} is being prepared`);
				this.#pending.delete(id);
				return;
			}
			const stored = await this.#stored();
			if (!stored.some((place) => place.id === id)) throw new Error(`no such place: ${id}`);
			await writeJson(
				this.path,
				stored.filter((place) => place.id !== id),
			);
			this.#fleets.delete(id);
		});
	}

	/** Clusters the user's kubeconfig knows; empty when kubectl is not installed. */
	async contexts(): Promise<readonly string[]> {
		const result = await this.run(["kubectl", "config", "get-contexts", "-o", "name"]).catch(() => undefined);
		return result?.exitCode === 0 ? result.stdout.split("\n").filter(Boolean) : [];
	}

	async #stored(): Promise<readonly StoredPlace[]> {
		const parsed = (await readJson(this.path)) ?? [];
		if (!Array.isArray(parsed) || !parsed.every(isStored)) throw new Error(`invalid places file: ${this.path}`);
		return parsed;
	}

	/** Serializes read-modify-write cycles on the places file across processes. */
	#exclusive<T>(operation: () => Promise<T>): Promise<T> {
		const run = this.#queue.then(() =>
			withFileLock(this.#lockPath, operation, "the places file is locked by another process"),
		);
		this.#queue = run.catch(() => undefined);
		return run;
	}
}
