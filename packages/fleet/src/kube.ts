import { randomUUID } from "node:crypto";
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
	LeftoverGajaeError,
	mustRun,
	runCommand,
} from "./runtime";

const PREFIX = "gajae-";
const MANAGED_KEY = "app.kubernetes.io/managed-by";
const MANAGED_VALUE = "gajae-fleet";
const MANAGED = `${MANAGED_KEY}=${MANAGED_VALUE}`;
const INSTANCE_LABEL = "app.kubernetes.io/instance";
/** Random per-create marker used to reconcile an ambiguous create failure. */
const ATTEMPT_LABEL = "gajae.way/attempt";
const CONTAINER = "gajae";
const CLAIM = "home";
/** uid of the image's `gajaeway` user. */
const UID = 1001;
const RECONCILE_ATTEMPTS = 3;
const RECONCILE_DELAY_MS = 20;

export interface OwnedGajae {
	readonly attempt: string;
	/** Server-assigned uid once it can be read. */
	readonly uid?: string;
	/** Image used when the gajae was created, so upgrades keep validating old ones. */
	readonly image?: string;
	/** Server-assigned uid of its home PVC once created. */
	readonly claimUid?: string;
	/** Set once deletion has started, so unfinished cleanup stays visible and retryable. */
	readonly deleting?: boolean;
}

/** Lets a runtime remember which creations it made, across process restarts. */
export interface KubeOwnershipStore {
	get(name: string): Promise<OwnedGajae | undefined>;
	set(name: string, record: OwnedGajae): Promise<void>;
	delete(name: string): Promise<void>;
	/** Atomic compare-and-swap style update under the store's lock. */
	update(name: string, change: (current: OwnedGajae | undefined) => OwnedGajae | undefined): Promise<void>;
	/** Every record in this store, including orphaned deletion records. */
	entries(): Promise<readonly (readonly [string, OwnedGajae])[]>;
}

/** Process-local ownership store; the app persists one with `Places`. */
export class MemoryOwnership implements KubeOwnershipStore {
	readonly #records = new Map<string, OwnedGajae>();

	async get(name: string): Promise<OwnedGajae | undefined> {
		return this.#records.get(name);
	}

	async set(name: string, record: OwnedGajae): Promise<void> {
		this.#records.set(name, record);
	}

	async delete(name: string): Promise<void> {
		this.#records.delete(name);
	}

	async update(name: string, change: (current: OwnedGajae | undefined) => OwnedGajae | undefined): Promise<void> {
		const next = change(this.#records.get(name));
		if (next === undefined) this.#records.delete(name);
		else this.#records.set(name, next);
	}

	async entries(): Promise<readonly (readonly [string, OwnedGajae])[]> {
		return [...this.#records.entries()];
	}
}

export interface KubeOptions {
	readonly image: string;
	readonly namespace: string;
	/** The host command that runs kubectl with `args` against the intended cluster. */
	readonly kubectl: (args: readonly string[]) => readonly string[];
	readonly storageClass?: string;
	readonly ownership?: KubeOwnershipStore;
}

/** Always explicit: following the current context could create or delete on the wrong cluster. */
export function contextKubectl(context: string): KubeOptions["kubectl"] {
	return (args) => ["kubectl", `--context=${context}`, ...args];
}

interface Capabilities {
	readonly add?: readonly string[];
	readonly drop?: readonly string[];
}

interface SecurityContext {
	readonly privileged?: boolean;
	readonly allowPrivilegeEscalation?: boolean;
	readonly runAsNonRoot?: boolean;
	readonly runAsUser?: number;
	readonly runAsGroup?: number;
	readonly fsGroup?: number;
	readonly fsGroupChangePolicy?: string;
	readonly readOnlyRootFilesystem?: boolean;
	readonly procMount?: string;
	readonly seccompProfile?: { readonly type?: string };
	readonly appArmorProfile?: { readonly type?: string };
	readonly capabilities?: Capabilities;
}

interface ContainerSpec {
	readonly name?: string;
	readonly image?: string;
	readonly command?: readonly string[];
	readonly args?: readonly string[];
	readonly env?: readonly unknown[];
	readonly envFrom?: readonly unknown[];
	readonly volumeMounts?: readonly { readonly name?: string; readonly mountPath?: string }[];
	readonly securityContext?: SecurityContext;
	readonly ports?: readonly unknown[];
	readonly livenessProbe?: unknown;
	readonly readinessProbe?: unknown;
	readonly startupProbe?: unknown;
	readonly lifecycle?: unknown;
	readonly stdin?: boolean;
	readonly stdinOnce?: boolean;
	readonly tty?: boolean;
	readonly workingDir?: string;
}

interface VolumeSpec {
	readonly name?: string;
	readonly persistentVolumeClaim?: { readonly claimName?: string };
}

interface PodSpec {
	readonly automountServiceAccountToken?: boolean;
	readonly hostNetwork?: boolean;
	readonly hostPID?: boolean;
	readonly hostIPC?: boolean;
	readonly shareProcessNamespace?: boolean;
	readonly serviceAccountName?: string;
	readonly hostAliases?: readonly unknown[];
	readonly imagePullSecrets?: readonly unknown[];
	readonly initContainers?: readonly ContainerSpec[];
	readonly ephemeralContainers?: readonly ContainerSpec[];
	readonly volumes?: readonly VolumeSpec[];
	readonly securityContext?: SecurityContext;
	readonly containers?: readonly ContainerSpec[];
}

interface StatefulSet {
	readonly metadata: {
		readonly name?: string;
		readonly uid?: string;
		readonly labels: Readonly<Record<string, string>>;
	};
	readonly spec: {
		readonly replicas?: number;
		readonly template?: {
			readonly metadata?: { readonly labels?: Readonly<Record<string, string>> };
			readonly spec?: PodSpec;
		};
		readonly volumeClaimTemplates?: readonly {
			readonly metadata?: {
				readonly name?: string;
				readonly labels?: Readonly<Record<string, string>>;
			};
		}[];
	};
	readonly status?: { readonly readyReplicas?: number };
}

interface Pod {
	readonly metadata: {
		readonly name?: string;
		readonly labels?: Readonly<Record<string, string>>;
		readonly ownerReferences?: readonly {
			readonly kind?: string;
			readonly name?: string;
			readonly uid?: string;
			readonly controller?: boolean;
		}[];
	};
	readonly spec?: PodSpec;
}

interface PersistentVolumeClaim {
	readonly metadata: {
		readonly name?: string;
		readonly uid?: string;
		readonly labels?: Readonly<Record<string, string>>;
	};
}

function stateOf(set: StatefulSet): GajaeState {
	if (set.spec.replicas === 0) return "stopped";
	return (set.status?.readyReplicas ?? 0) > 0 ? "running" : "starting";
}

function failure(command: readonly string[], result: CommandResult): Error {
	const detail = result.stderr.trim().slice(-2000);
	return new Error(`${command.slice(0, 2).join(" ")} exited ${result.exitCode}${detail ? `: ${detail}` : ""}`);
}

function notFound(result: CommandResult): boolean {
	return /NotFound|not found/i.test(result.stderr);
}

function parseJson<T>(text: string): T | undefined {
	try {
		const value = JSON.parse(text) as unknown;
		return value !== null && typeof value === "object" ? (value as T) : undefined;
	} catch {
		return undefined;
	}
}

function identityOf(record: OwnedGajae): string | undefined {
	return record.uid === undefined ? undefined : `uid:${record.uid}`;
}

function expectedUid(name: string, identity: string): string {
	if (!identity.startsWith("uid:") || identity.length === 4)
		throw new IdentityMismatchError(`${name} is not the issue that failed`);
	return identity.slice(4);
}

/** Names a create whose server-assigned uid is still unknown. */
const ATTEMPT_IDENTITY = "attempt:";

function claimTemplateNameOf(attempt: string): string {
	return `${CLAIM}-${attempt}`;
}

function claimNameOf(name: string, attempt: string): string {
	return `${claimTemplateNameOf(attempt)}-${PREFIX}${name}-0`;
}

const CONTAINER_KEYS = new Set([
	"name",
	"image",
	"command",
	"args",
	"env",
	"envFrom",
	"volumeMounts",
	"securityContext",
	"resources",
	"imagePullPolicy",
	"terminationMessagePath",
	"terminationMessagePolicy",
	"ports",
	"livenessProbe",
	"readinessProbe",
	"startupProbe",
	"lifecycle",
	"stdin",
	"stdinOnce",
	"tty",
	"workingDir",
]);
const CONTAINER_SECURITY_KEYS = new Set([
	"privileged",
	"allowPrivilegeEscalation",
	"runAsNonRoot",
	"runAsUser",
	"runAsGroup",
	"readOnlyRootFilesystem",
	"procMount",
	"seccompProfile",
	"appArmorProfile",
	"capabilities",
]);
const POD_SECURITY_KEYS = new Set([
	"runAsNonRoot",
	"runAsUser",
	"runAsGroup",
	"fsGroup",
	"fsGroupChangePolicy",
	"seccompProfile",
]);

function validContainer(
	container: ContainerSpec | undefined,
	image: string | undefined,
	claimTemplate: string,
): boolean {
	if (container?.name !== CONTAINER || container.image !== image) return false;
	if (Object.keys(container).some((key) => !CONTAINER_KEYS.has(key))) return false;
	if (
		container.lifecycle !== undefined ||
		container.livenessProbe !== undefined ||
		container.readinessProbe !== undefined ||
		container.startupProbe !== undefined ||
		(container.ports?.length ?? 0) > 0 ||
		container.stdin === true ||
		container.stdinOnce === true ||
		container.tty === true ||
		(container.workingDir !== undefined && container.workingDir !== "")
	)
		return false;
	if ((container.command?.length ?? 0) > 0 || (container.args?.length ?? 0) > 0) return false;
	if ((container.env?.length ?? 0) > 0 || (container.envFrom?.length ?? 0) > 0) return false;
	const security = container.securityContext;
	if (security === undefined) return false;
	if (Object.keys(security).some((key) => !CONTAINER_SECURITY_KEYS.has(key))) return false;
	const capabilities = security.capabilities;
	const mounts = container.volumeMounts;
	return (
		security.privileged !== true &&
		security.allowPrivilegeEscalation === false &&
		security.runAsNonRoot !== false &&
		(security.runAsUser === undefined || security.runAsUser === UID) &&
		(security.runAsGroup === undefined || security.runAsGroup === UID) &&
		security.readOnlyRootFilesystem !== false &&
		(security.procMount === undefined || security.procMount === "Default") &&
		(security.seccompProfile === undefined || security.seccompProfile.type === "RuntimeDefault") &&
		(security.appArmorProfile === undefined || security.appArmorProfile.type === "RuntimeDefault") &&
		capabilities?.drop?.length === 1 &&
		capabilities.drop[0] === "ALL" &&
		(capabilities.add?.length ?? 0) === 0 &&
		mounts?.length === 1 &&
		mounts[0]?.name === claimTemplate &&
		mounts[0]?.mountPath === "/data"
	);
}

function validSecurity(security: SecurityContext | undefined): boolean {
	if (
		security?.runAsNonRoot !== true ||
		security.runAsUser !== UID ||
		security.runAsGroup !== UID ||
		security.fsGroup !== UID ||
		security.fsGroupChangePolicy !== "OnRootMismatch" ||
		security.seccompProfile?.type !== "RuntimeDefault" ||
		Object.keys(security).some((key) => !POD_SECURITY_KEYS.has(key))
	)
		return false;
	return true;
}

function validVolumes(volumes: readonly VolumeSpec[] | undefined, name: string, attempt: string): boolean {
	if (volumes === undefined || volumes.length === 0) return true;
	if (volumes.length !== 1) return false;
	const volume = volumes[0];
	if (volume?.name !== claimTemplateNameOf(attempt)) return false;
	const keys = Object.keys(volume);
	return (
		keys.every((key) => key === "name" || key === "persistentVolumeClaim") &&
		volume.persistentVolumeClaim?.claimName === claimNameOf(name, attempt)
	);
}

function validPodSpec(
	spec: PodSpec | undefined,
	name: string,
	image: string | undefined,
	requireVolumesHome: boolean,
	attempt: string,
): boolean {
	if (
		spec?.automountServiceAccountToken !== false ||
		spec.hostNetwork === true ||
		spec.hostPID === true ||
		spec.hostIPC === true ||
		spec.shareProcessNamespace === true ||
		(spec.hostAliases?.length ?? 0) > 0 ||
		(spec.serviceAccountName !== undefined &&
			spec.serviceAccountName !== "" &&
			spec.serviceAccountName !== "default") ||
		(spec.initContainers?.length ?? 0) > 0 ||
		(spec.ephemeralContainers?.length ?? 0) > 0 ||
		!validSecurity(spec.securityContext) ||
		(spec.containers?.length ?? 0) !== 1 ||
		!validContainer(spec.containers?.[0], image, claimTemplateNameOf(attempt))
	)
		return false;
	if (!validVolumes(spec.volumes, name, attempt)) return false;
	if (requireVolumesHome && (spec.volumes?.length ?? 0) !== 1) return false;
	return true;
}

/** Enterprise runtime: each gajae is a single-replica StatefulSet with its own volume. */
export class KubeRuntime implements GajaeRuntime {
	readonly ownership: KubeOwnershipStore;

	constructor(
		readonly options: KubeOptions,
		readonly run: CommandRunner = runCommand,
	) {
		this.ownership = options.ownership ?? new MemoryOwnership();
	}

	async list(): Promise<readonly Gajae[]> {
		const output = await mustRun(this.run, this.#kubectl("get", "statefulset", "-l", MANAGED, "-o", "json"));
		const gajaes: Gajae[] = [];
		const present = new Set<string>();
		for (const set of parseJson<{ items?: StatefulSet[] }>(output)?.items ?? []) {
			if (set.metadata.name !== undefined) present.add(set.metadata.name);
			const name = this.#nameOf(set);
			if (name === undefined) continue;
			let record = await this.ownership.get(name);
			if (record && record.uid === undefined) record = await this.#settleProvisional(name, set, record);
			if (record && record.uid !== undefined && record.claimUid === undefined && this.#matches(set, name, record))
				record = await this.#reconcileClaim(name, record);
			if (!record || record.uid === undefined || !this.#matches(set, name, record)) continue;
			gajaes.push({
				name,
				state: record.deleting ? "broken" : stateOf(set),
				identity: `uid:${record.uid}`,
			});
		}
		for (const [name, record] of await this.ownership.entries()) {
			if (!record.deleting || present.has(`${PREFIX}${name}`)) continue;
			try {
				assertGajaeName(name);
			} catch {
				continue;
			}
			gajaes.push({
				name,
				state: "broken",
				...(record.uid === undefined ? {} : { identity: `uid:${record.uid}` }),
			});
		}
		return gajaes;
	}

	async create(name: string, size: GajaeSize): Promise<string> {
		await this.#reconcileProvisionalByName(name);
		const orphan = await this.ownership.get(name);
		if (orphan?.deleting) {
			await this.delete(name);
			if ((await this.ownership.get(name))?.deleting) throw new Error(`${name} still has unfinished deletion`);
		} else if (orphan?.uid !== undefined && (await this.#getStatefulSet(name))) {
			// Never replace the record of a live gajae: an ambiguous failure below keeps
			// the new attempt marker, which would leave the existing one unowned.
			throw new Error(`${name} already exists`);
		}
		const attempt = randomUUID();
		const manifest = this.manifest(name, size, attempt);
		// Remember the attempt and image before the API server can accept the object,
		// so an accepted create whose response is lost is still reconcilable.
		let prior: OwnedGajae | undefined;
		await this.ownership.update(name, (current) => {
			prior = current;
			return { attempt, image: this.options.image };
		});
		const command = this.#kubectl("create", "-f", "-", "-o", "json");
		let result: CommandResult;
		try {
			result = await this.run(command, JSON.stringify(manifest));
		} catch (error) {
			const cause = error instanceof Error ? error : new Error(String(error));
			throw await this.#reconcileCreate(name, attempt, this.options.image, cause, prior);
		}
		if (result.exitCode !== 0) {
			const cause = failure(command, result);
			if (/already exists/i.test(result.stderr)) {
				await this.#restoreOwnership(name, prior, attempt);
				throw cause;
			}
			throw await this.#reconcileCreate(name, attempt, this.options.image, cause, prior);
		}
		let set = parseJson<StatefulSet>(result.stdout);
		if (!set) {
			try {
				set = await this.#getStatefulSet(name);
			} catch (error) {
				throw new LeftoverGajaeError(
					`${name} was created but its identity could not be verified: ${(error as Error).message}`,
					`${ATTEMPT_IDENTITY}${attempt}`,
				);
			}
		}
		if (
			!set ||
			!this.#validSet(set, name) ||
			set.metadata.labels[ATTEMPT_LABEL] !== attempt ||
			set.metadata.uid === undefined
		) {
			throw new LeftoverGajaeError(
				`${name} was created but did not match its creation attempt`,
				`${ATTEMPT_IDENTITY}${attempt}`,
			);
		}
		const uid = set.metadata.uid;
		const base: OwnedGajae = { attempt, uid, image: this.options.image };
		const identity = `uid:${uid}`;
		try {
			let saved = false;
			await this.ownership.update(name, (current) => {
				if (current?.attempt !== attempt) return current;
				saved = true;
				return base;
			});
			if (!saved) throw new LeftoverGajaeError(`${name} was created but its ownership was superseded`, identity);
		} catch (error) {
			if (error instanceof LeftoverGajaeError) throw error;
			throw new LeftoverGajaeError(
				`${name} was created but its identity could not be saved: ${(error as Error).message}`,
				identity,
			);
		}
		try {
			this.#validateTemplate(set, base);
			await this.#ready(name);
			const claim = await this.#requireCreatedClaim(name, base);
			const record: OwnedGajae = { ...base, claimUid: claim.metadata.uid };
			let saved = false;
			await this.ownership.update(name, (current) => {
				if (current?.attempt !== attempt || current.uid !== uid) return current;
				saved = true;
				return record;
			});
			if (!saved) throw new LeftoverGajaeError(`${name} was created but its ownership was superseded`, identity);
			return identity;
		} catch (error) {
			if (error instanceof LeftoverGajaeError) throw error;
			throw await discardFailed(this, name, error as Error, identity);
		}
	}

	async verify(name: string): Promise<void> {
		const { set, record } = await this.#requireOwned(name);
		this.#validateTemplate(set, record);
		await this.#requireOwnedClaim(name, record);
		await this.#requireOwnedPod(name, set, record);
	}

	async start(name: string): Promise<void> {
		const { set, record } = await this.#requireOwned(name);
		this.#validateTemplate(set, record);
		await this.#requireOwnedClaim(name, record);
		await this.#scale(name, 1);
		await this.#ready(name);
		await this.#requireOwnedPod(name, set, record);
	}

	async stop(name: string): Promise<void> {
		const { set, record } = await this.#requireOwned(name);
		this.#validateTemplate(set, record);
		await this.#scale(name, 0);
	}

	async delete(name: string, identity?: string): Promise<void> {
		assertGajaeName(name);
		if (identity?.startsWith(ATTEMPT_IDENTITY)) {
			const settled = await this.#settleAttempt(name, identity.slice(ATTEMPT_IDENTITY.length));
			return settled === undefined ? undefined : this.delete(name, settled);
		}
		const expected = identity === undefined ? undefined : expectedUid(name, identity);
		const set = await this.#getStatefulSet(name);
		let record = await this.ownership.get(name);
		if (record && record.uid === undefined && set) record = await this.#settleProvisional(name, set, record);
		let verified: OwnedGajae;
		let setUid: string | undefined;
		if (set) {
			const valid = this.#validSet(set, name) && set.metadata.uid !== undefined;
			const attempt = set.metadata.labels[ATTEMPT_LABEL];
			if (expected !== undefined) {
				if (!valid || set.metadata.uid !== expected)
					throw new IdentityMismatchError(`${name} is not the issue that failed`);
				if (record && record.attempt !== attempt)
					throw new IdentityMismatchError(`${name} is not the issue that failed`);
				if (record?.uid !== undefined && record.uid !== expected)
					throw new IdentityMismatchError(`${name} is not the issue that failed`);
				verified = {
					attempt: attempt ?? "",
					uid: expected,
					...(record?.image === undefined ? {} : { image: record.image }),
					...(record?.claimUid === undefined ? {} : { claimUid: record.claimUid }),
				};
				setUid = expected;
			} else {
				if (!valid || !record || record.uid === undefined || !this.#matches(set, name, record))
					throw new Error(`${name} is not owned by this fleet`);
				verified = record;
				setUid = record.uid;
			}
		} else {
			if (expected !== undefined) {
				if (record !== undefined && identityOf(record) !== identity)
					throw new IdentityMismatchError(`${name} is not the issue that failed`);
				if (record === undefined) return;
				verified = record;
			} else if (record !== undefined && record.uid !== undefined) {
				verified = record;
			} else return;
		}
		const claim = await this.#readClaim(name, verified.attempt);
		if (claim && !this.#claimMatches(claim, name, verified, false)) {
			if (expected !== undefined && setUid !== undefined) {
				// The StatefulSet is proven to be ours, but its volume is not: remove
				// only the owned StatefulSet and leave the unproven claim untouched.
				await this.#markDeleting(name, verified);
				await this.#deleteStatefulSet(name, setUid);
				await this.#forgetVerified(name, verified);
				return;
			}
			if (setUid === undefined && verified.deleting) {
				// A previous deletion already removed the set; leave the foreign volume
				// untouched and forget only our finished deletion record.
				await this.#forgetVerified(name, verified);
				return;
			}
			throw new Error(`${name}'s volume is not owned by this fleet`);
		}
		let claimUid: string | undefined;
		if (claim !== undefined) {
			claimUid = claim.metadata.uid;
			if (claimUid === undefined) throw new Error(`${name}'s volume identity could not be verified`);
		}
		await this.#markDeleting(name, verified, claimUid);
		if (setUid !== undefined) await this.#deleteStatefulSet(name, setUid);
		if (claimUid !== undefined) await this.#deleteClaim(name, verified.attempt, claimUid);
		await this.#forgetVerified(name, verified);
	}

	async exec(name: string, command: readonly string[], stdin?: string): Promise<CommandResult> {
		await this.verify(name);
		return this.run(this.hostCommand(name, command), stdin);
	}

	hostCommand(name: string, command: readonly string[]): readonly string[] {
		assertGajaeName(name);
		return this.#kubectl("exec", "-i", `${PREFIX}${name}-0`, "-c", CONTAINER, "--", ...command);
	}

	manifest(name: string, size: GajaeSize, attempt: string = randomUUID()): object {
		assertGajaeName(name);
		const labels = {
			[MANAGED_KEY]: MANAGED_VALUE,
			[INSTANCE_LABEL]: name,
			[ATTEMPT_LABEL]: attempt,
		};
		const claimTemplate = claimTemplateNameOf(attempt);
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
								volumeMounts: [{ name: claimTemplate, mountPath: "/data" }],
							},
						],
					},
				},
				volumeClaimTemplates: [
					{
						metadata: { name: claimTemplate, labels },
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

	/** Looks up the uid of an unverified create, or returns undefined when it made nothing. */
	async #settleAttempt(name: string, attempt: string): Promise<string | undefined> {
		const set = await this.#getStatefulSet(name);
		if (!set) return undefined;
		const uid = set.metadata.uid;
		if (!this.#validSet(set, name) || set.metadata.labels[ATTEMPT_LABEL] !== attempt || uid === undefined)
			throw new IdentityMismatchError(`${name} is not the issue that failed`);
		let settled = false;
		await this.ownership.update(name, (current) => {
			if (current !== undefined && current.attempt !== attempt) return current;
			if (current?.uid !== undefined && current.uid !== uid) return current;
			settled = true;
			return { attempt, uid, image: current?.image ?? this.options.image };
		});
		if (!settled) throw new IdentityMismatchError(`${name} is not the issue that failed`);
		return `uid:${uid}`;
	}

	/** Reconciles a non-conflict create failure against the per-attempt marker. */
	async #reconcileCreate(
		name: string,
		attempt: string,
		image: string,
		cause: Error,
		prior: OwnedGajae | undefined,
	): Promise<never> {
		let set: StatefulSet | undefined;
		let lookupError: Error | undefined;
		for (let round = 0; round < RECONCILE_ATTEMPTS; round++) {
			try {
				set = await this.#getStatefulSet(name);
				lookupError = undefined;
			} catch (error) {
				set = undefined;
				lookupError = error as Error;
			}
			if (set !== undefined || round === RECONCILE_ATTEMPTS - 1) break;
			// A committed create can still land after the failed response was observed.
			await Bun.sleep(RECONCILE_DELAY_MS);
		}
		if (!set) {
			if (lookupError) {
				// The outcome is unresolved, so keep the attempt marker for a later reconciliation.
				throw new LeftoverGajaeError(
					`${cause.message}\n${name} could not be verified after an ambiguous create failure: ${lookupError.message}`,
					`${ATTEMPT_IDENTITY}${attempt}`,
				);
			}
			// Even repeated NotFound can lose to a late commit; keep the marker durable.
			throw new LeftoverGajaeError(
				`${cause.message}\n${name} could not be verified after an ambiguous create failure: no object appeared`,
				`${ATTEMPT_IDENTITY}${attempt}`,
			);
		}
		if (!this.#validSet(set, name) || set.metadata.labels[ATTEMPT_LABEL] !== attempt || !set.metadata.uid) {
			// A different existing object owns the name: definite conflict, never touched.
			await this.#restoreOwnership(name, prior, attempt);
			throw cause;
		}
		const base: OwnedGajae = { attempt, uid: set.metadata.uid, image };
		const identity = identityOf(base);
		try {
			let saved = false;
			await this.ownership.update(name, (current) => {
				if (current?.attempt !== attempt) return current;
				saved = true;
				return base;
			});
			if (!saved) throw new LeftoverGajaeError(`${name} was created but its ownership was superseded`, identity);
		} catch (error) {
			if (error instanceof LeftoverGajaeError) throw error;
			throw new LeftoverGajaeError(
				`${cause.message}\n${name} was created but its identity could not be saved: ${(error as Error).message}`,
				identity,
			);
		}
		throw await discardFailed(this, name, cause, identity);
	}

	/** Restores the previous record only if this attempt still owns the provisional slot. */
	async #restoreOwnership(name: string, prior: OwnedGajae | undefined, attempt: string): Promise<void> {
		await this.ownership.update(name, (current) => {
			if (current?.attempt !== attempt || current.uid !== undefined) return current;
			return prior;
		});
	}

	/** Persists deletion progress before removing resources so failures stay retryable. */
	async #markDeleting(name: string, verified: OwnedGajae, claimUid?: string): Promise<void> {
		await this.ownership.update(name, (current) => {
			const nextClaimUid = claimUid ?? current?.claimUid ?? verified.claimUid;
			if (current === undefined) {
				if (verified.attempt === "") return current;
				return {
					attempt: verified.attempt,
					...(verified.uid === undefined ? {} : { uid: verified.uid }),
					...(verified.image === undefined ? {} : { image: verified.image }),
					...(nextClaimUid === undefined ? {} : { claimUid: nextClaimUid }),
					deleting: true,
				};
			}
			if (current.attempt !== verified.attempt) return current;
			if (verified.uid !== undefined && current.uid !== undefined && current.uid !== verified.uid) return current;
			return {
				...current,
				...(current.uid === undefined && verified.uid !== undefined ? { uid: verified.uid } : {}),
				...(nextClaimUid === undefined ? {} : { claimUid: nextClaimUid }),
				deleting: true,
			};
		});
	}

	/** Removes ownership only if it still refers to the creation deletion verified. */
	async #forgetVerified(name: string, verified: OwnedGajae): Promise<void> {
		await this.ownership.update(name, (current) => {
			if (current === undefined) return undefined;
			if (current.attempt !== verified.attempt) return current;
			if (current.uid !== undefined && current.uid !== verified.uid) return current;
			return undefined;
		});
	}

	async #requireOwned(name: string): Promise<{ readonly set: StatefulSet; readonly record: OwnedGajae }> {
		assertGajaeName(name);
		const set = await this.#getStatefulSet(name);
		if (!set) throw new Error(`${name} does not exist`);
		let record = await this.ownership.get(name);
		if (record && record.uid === undefined) record = await this.#settleProvisional(name, set, record);
		if (record && record.uid !== undefined && record.claimUid === undefined && this.#matches(set, name, record))
			record = await this.#reconcileClaim(name, record);
		if (!record || record.uid === undefined || !this.#matches(set, name, record))
			throw new Error(`${name} is not owned by this fleet`);
		if (record.deleting) throw new Error(`${name} is being deleted`);
		return { set, record };
	}

	/** Persists the PVC uid for a record that crashed between the set and claim saves. */
	async #reconcileClaim(name: string, record: OwnedGajae): Promise<OwnedGajae | undefined> {
		if (record.uid === undefined || record.claimUid !== undefined) return record;
		const claim = await this.#readClaim(name, record.attempt);
		if (!claim?.metadata || claim.metadata.uid === undefined || !this.#claimMatches(claim, name, record, false))
			return record;
		const claimUid = claim.metadata.uid;
		await this.ownership.update(name, (current) => {
			if (current?.attempt !== record.attempt || current.uid !== record.uid) return current;
			if (current.claimUid !== undefined) return current;
			return { ...current, claimUid };
		});
		return await this.ownership.get(name);
	}

	/** Settles a provisional record only when the live StatefulSet proves the same attempt. */
	async #settleProvisional(name: string, set: StatefulSet, record: OwnedGajae): Promise<OwnedGajae | undefined> {
		if (
			!this.#validSet(set, name) ||
			set.metadata.uid === undefined ||
			set.metadata.labels[ATTEMPT_LABEL] !== record.attempt
		)
			return record;
		const uid = set.metadata.uid;
		const claim = await this.#readClaim(name, record.attempt);
		const claimUid = claim && this.#claimMatches(claim, name, record, false) ? claim.metadata.uid : undefined;
		await this.ownership.update(name, (current) => {
			if (current?.attempt !== record.attempt || current.uid !== undefined) return current;
			return {
				attempt: record.attempt,
				uid,
				...(record.image === undefined ? {} : { image: record.image }),
				...(claimUid === undefined ? {} : { claimUid }),
				...(current.deleting ? { deleting: true } : {}),
			};
		});
		return await this.ownership.get(name);
	}

	async #reconcileProvisionalByName(name: string): Promise<void> {
		const record = await this.ownership.get(name);
		if (!record || record.uid !== undefined) return;
		const set = await this.#getStatefulSet(name);
		if (set) await this.#settleProvisional(name, set, record);
	}

	#nameOf(set: StatefulSet): string | undefined {
		const name = set.metadata.labels[INSTANCE_LABEL];
		if (name === undefined || set.metadata.name !== `${PREFIX}${name}`) return undefined;
		try {
			assertGajaeName(name);
		} catch {
			return undefined;
		}
		return name;
	}

	#validSet(set: StatefulSet, name: string): boolean {
		return (
			set.metadata.name === `${PREFIX}${name}` &&
			set.metadata.labels[MANAGED_KEY] === MANAGED_VALUE &&
			set.metadata.labels[INSTANCE_LABEL] === name
		);
	}

	#matches(set: StatefulSet, name: string, record: OwnedGajae): boolean {
		return (
			record.uid !== undefined &&
			this.#validSet(set, name) &&
			set.metadata.labels[ATTEMPT_LABEL] === record.attempt &&
			set.metadata.uid === record.uid
		);
	}

	#validateTemplate(set: StatefulSet, record: OwnedGajae): void {
		const template = set.spec.template;
		const labels = template?.metadata?.labels ?? {};
		const image = record.image ?? this.options.image;
		const claims = set.spec.volumeClaimTemplates;
		const claimTemplate = claims?.length === 1 ? claims[0]?.metadata : undefined;
		const claimLabels = claimTemplate?.labels ?? {};
		if (
			labels[MANAGED_KEY] !== MANAGED_VALUE ||
			labels[INSTANCE_LABEL] !== set.metadata.labels[INSTANCE_LABEL] ||
			labels[ATTEMPT_LABEL] !== record.attempt ||
			claimTemplate?.name !== claimTemplateNameOf(record.attempt) ||
			claimLabels[MANAGED_KEY] !== MANAGED_VALUE ||
			claimLabels[INSTANCE_LABEL] !== set.metadata.labels[INSTANCE_LABEL] ||
			claimLabels[ATTEMPT_LABEL] !== record.attempt ||
			!validPodSpec(template?.spec, set.metadata.labels[INSTANCE_LABEL] ?? "", image, false, record.attempt)
		)
			throw new Error("the gajae StatefulSet does not match the fleet template");
	}

	async #requireOwnedPod(name: string, set: StatefulSet, record: OwnedGajae): Promise<void> {
		const podName = `${PREFIX}${name}-0`;
		const command = this.#kubectl("get", "pod", podName, "-o", "json");
		const result = await this.run(command);
		if (result.exitCode !== 0) throw failure(command, result);
		const pod = parseJson<Pod>(result.stdout);
		const labels = pod?.metadata.labels ?? {};
		const owner = pod?.metadata.ownerReferences?.find(
			(reference) =>
				reference.kind === "StatefulSet" &&
				reference.name === set.metadata.name &&
				reference.uid === set.metadata.uid &&
				reference.controller === true,
		);
		const image = record.image ?? this.options.image;
		if (
			!pod ||
			pod.metadata.name !== podName ||
			labels[MANAGED_KEY] !== MANAGED_VALUE ||
			labels[INSTANCE_LABEL] !== name ||
			labels[ATTEMPT_LABEL] !== record.attempt ||
			owner === undefined ||
			!validPodSpec(pod.spec, name, image, true, record.attempt)
		)
			throw new Error(`${name} is not running the pod this fleet created`);
	}

	async #getStatefulSet(name: string): Promise<StatefulSet | undefined> {
		const command = this.#kubectl("get", "statefulset", `${PREFIX}${name}`, "-o", "json");
		const result = await this.run(command);
		if (result.exitCode !== 0) {
			if (notFound(result)) return undefined;
			throw failure(command, result);
		}
		const set = parseJson<StatefulSet>(result.stdout);
		if (!set) throw new Error(`invalid statefulset response for ${name}`);
		return set;
	}

	async #readClaim(name: string, attempt: string): Promise<PersistentVolumeClaim | undefined> {
		const command = this.#kubectl("get", "persistentvolumeclaim", claimNameOf(name, attempt), "-o", "json");
		const result = await this.run(command);
		if (result.exitCode !== 0) {
			if (notFound(result)) return undefined;
			throw failure(command, result);
		}
		const claim = parseJson<PersistentVolumeClaim>(result.stdout);
		if (!claim) throw new Error(`invalid persistentvolumeclaim response for ${name}`);
		return claim;
	}

	async #requireCreatedClaim(name: string, record: OwnedGajae): Promise<PersistentVolumeClaim> {
		let claim: PersistentVolumeClaim | undefined;
		let lastError: Error | undefined;
		for (let round = 0; round < RECONCILE_ATTEMPTS; round++) {
			try {
				claim = await this.#readClaim(name, record.attempt);
				lastError = undefined;
			} catch (error) {
				claim = undefined;
				lastError = error as Error;
			}
			if (claim !== undefined || round === RECONCILE_ATTEMPTS - 1) break;
			await Bun.sleep(RECONCILE_DELAY_MS);
		}
		if (!claim) {
			if (lastError) throw lastError;
			throw new Error(`${name}'s volume does not exist`);
		}
		if (!this.#claimMatches(claim, name, record, false) || claim.metadata.uid === undefined)
			throw new Error(`${name}'s volume is not owned by this fleet`);
		return claim;
	}

	async #requireOwnedClaim(name: string, record: OwnedGajae): Promise<void> {
		const claim = await this.#readClaim(name, record.attempt);
		if (!claim || !this.#claimMatches(claim, name, record))
			throw new Error(`${name}'s volume is not owned by this fleet`);
	}

	#claimMatches(claim: PersistentVolumeClaim, name: string, record: OwnedGajae, requireRecordedUid = true): boolean {
		const labels = claim.metadata.labels ?? {};
		return (
			claim.metadata.name === claimNameOf(name, record.attempt) &&
			labels[MANAGED_KEY] === MANAGED_VALUE &&
			labels[INSTANCE_LABEL] === name &&
			labels[ATTEMPT_LABEL] === record.attempt &&
			(record.claimUid !== undefined ? claim.metadata.uid === record.claimUid : !requireRecordedUid)
		);
	}

	async #deleteStatefulSet(name: string, uid: string): Promise<void> {
		const path = `/apis/apps/v1/namespaces/${encodeURIComponent(this.options.namespace)}/statefulsets/${PREFIX}${name}`;
		await this.#deleteByUid(path, uid);
	}

	async #deleteClaim(name: string, attempt: string, uid: string): Promise<void> {
		const claim = claimNameOf(name, attempt);
		const path = `/api/v1/namespaces/${encodeURIComponent(this.options.namespace)}/persistentvolumeclaims/${encodeURIComponent(claim)}`;
		await this.#deleteByUid(path, uid);
	}

	async #deleteByUid(path: string, uid: string): Promise<void> {
		const command = this.#kubectl("delete", "--raw", path, "-f", "-");
		const body = JSON.stringify({
			apiVersion: "v1",
			kind: "DeleteOptions",
			propagationPolicy: "Background",
			preconditions: { uid },
		});
		const result = await this.run(command, body);
		if (result.exitCode === 0 || notFound(result)) return;
		throw failure(command, result);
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
