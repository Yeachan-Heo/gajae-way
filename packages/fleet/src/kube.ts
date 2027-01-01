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

const PREFIX = "gajae-";
const MANAGED = "app.kubernetes.io/managed-by=gajae-fleet";
const INSTANCE_LABEL = "app.kubernetes.io/instance";
const CONTAINER = "gajae";
/** uid of the image's `gajaeway` user. */
const UID = 1001;

export interface KubeOptions {
	readonly image: string;
	readonly namespace: string;
	/** The host command that runs kubectl with `args` against the intended cluster. */
	readonly kubectl: (args: readonly string[]) => readonly string[];
	readonly storageClass?: string;
}

/** Always explicit: following the current context could create or delete on the wrong cluster. */
export function contextKubectl(context: string): KubeOptions["kubectl"] {
	return (args) => ["kubectl", `--context=${context}`, ...args];
}

interface StatefulSet {
	readonly metadata: { readonly labels: Readonly<Record<string, string>> };
	readonly spec: { readonly replicas?: number };
	readonly status?: { readonly readyReplicas?: number };
}

function stateOf(set: StatefulSet): GajaeState {
	if (set.spec.replicas === 0) return "stopped";
	return (set.status?.readyReplicas ?? 0) > 0 ? "running" : "starting";
}

/** Enterprise runtime: each gajae is a single-replica StatefulSet with its own volume. */
export class KubeRuntime implements GajaeRuntime {
	constructor(
		readonly options: KubeOptions,
		readonly run: CommandRunner = runCommand,
	) {}

	async list(): Promise<readonly Gajae[]> {
		const output = await mustRun(this.run, this.#kubectl("get", "statefulset", "-l", MANAGED, "-o", "json"));
		return (JSON.parse(output) as { items: StatefulSet[] }).items.map((set) => ({
			name: set.metadata.labels[INSTANCE_LABEL] ?? "",
			state: stateOf(set),
		}));
	}

	async create(name: string, size: GajaeSize): Promise<void> {
		// `create`, unlike `apply`, refuses to overwrite an existing gajae.
		await mustRun(this.run, this.#kubectl("create", "-f", "-"), JSON.stringify(this.manifest(name, size)));
		try {
			await this.#ready(name);
		} catch (error) {
			throw await discardFailed(this, name, error as Error);
		}
	}

	async start(name: string): Promise<void> {
		await this.#scale(name, 1);
		await this.#ready(name);
	}

	async stop(name: string): Promise<void> {
		await this.#scale(name, 0);
	}

	async delete(name: string): Promise<void> {
		assertGajaeName(name);
		// The claim outlives its StatefulSet unless it is deleted too.
		const selector = `${MANAGED},${INSTANCE_LABEL}=${name}`;
		await mustRun(this.run, this.#kubectl("delete", "statefulset,persistentvolumeclaim", "-l", selector));
	}

	exec(name: string, command: readonly string[], stdin?: string): Promise<CommandResult> {
		return this.run(this.hostCommand(name, command), stdin);
	}

	hostCommand(name: string, command: readonly string[]): readonly string[] {
		assertGajaeName(name);
		return this.#kubectl("exec", "-i", `${PREFIX}${name}-0`, "-c", CONTAINER, "--", ...command);
	}

	manifest(name: string, size: GajaeSize): object {
		assertGajaeName(name);
		const labels = { "app.kubernetes.io/managed-by": "gajae-fleet", [INSTANCE_LABEL]: name };
		return {
			apiVersion: "apps/v1",
			kind: "StatefulSet",
			metadata: { name: `${PREFIX}${name}`, labels },
			spec: {
				// Two gateways must never share one home, which a StatefulSet guarantees.
				replicas: 1,
				serviceName: `${PREFIX}${name}`,
				selector: { matchLabels: labels },
				template: {
					metadata: { labels },
					spec: {
						automountServiceAccountToken: false,
						// Longer than the gateway's own 40s stop budget.
						terminationGracePeriodSeconds: 60,
						securityContext: {
							runAsNonRoot: true,
							runAsUser: UID,
							runAsGroup: UID,
							fsGroup: UID,
							fsGroupChangePolicy: "OnRootMismatch",
							seccompProfile: { type: "RuntimeDefault" },
						},
						containers: [
							{
								name: CONTAINER,
								image: this.options.image,
								securityContext: { allowPrivilegeEscalation: false, capabilities: { drop: ["ALL"] } },
								resources: {
									requests: { cpu: "250m", memory: "1Gi" },
									limits: { cpu: String(size.cpus), memory: `${size.memoryGiB}Gi` },
								},
								// The whole home persists: gateway state and the CLIs' own logins.
								volumeMounts: [{ name: "home", mountPath: "/data" }],
							},
						],
					},
				},
				volumeClaimTemplates: [
					{
						metadata: { name: "home", labels },
						spec: {
							accessModes: ["ReadWriteOnce"],
							...(this.options.storageClass ? { storageClassName: this.options.storageClass } : {}),
							resources: { requests: { storage: `${size.diskGiB}Gi` } },
						},
					},
				],
			},
		};
	}

	/** Waits until the pod accepts `exec`; pulling the image on a new node takes the longest. */
	async #ready(name: string): Promise<void> {
		await mustRun(this.run, this.#kubectl("rollout", "status", `statefulset/${PREFIX}${name}`, "--timeout=10m"));
	}

	async #scale(name: string, replicas: number): Promise<void> {
		assertGajaeName(name);
		await mustRun(this.run, this.#kubectl("scale", `statefulset/${PREFIX}${name}`, `--replicas=${replicas}`));
	}

	#kubectl(...args: readonly string[]): readonly string[] {
		return this.options.kubectl([`--namespace=${this.options.namespace}`, ...args]);
	}
}
