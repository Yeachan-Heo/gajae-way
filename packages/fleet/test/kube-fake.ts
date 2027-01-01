import type { CommandRunner } from "../src/runtime";

interface DeleteOptions {
	readonly preconditions?: { readonly uid?: string };
}

function parseOptions(stdin?: string): DeleteOptions {
	if (!stdin) return {};
	try {
		const value = JSON.parse(stdin) as unknown;
		return value !== null && typeof value === "object" ? (value as DeleteOptions) : {};
	} catch {
		return {};
	}
}

interface Manifest {
	readonly metadata: { readonly name: string; readonly labels?: Readonly<Record<string, string>> };
	readonly spec: {
		readonly template: {
			readonly metadata: { readonly labels?: Readonly<Record<string, string>> };
			readonly spec: {
				readonly containers?: readonly { readonly name?: string; readonly image?: string }[];
				readonly [key: string]: unknown;
			};
		};
		readonly volumeClaimTemplates?: readonly {
			readonly metadata: {
				readonly name?: string;
				readonly labels?: Readonly<Record<string, string>>;
			};
		}[];
	};
}

/** In-memory kubectl simulator for the KubeRuntime ownership/identity tests. */
export class FakeKube {
	readonly sets = new Map<string, Record<string, unknown>>();
	readonly pods = new Map<string, Record<string, unknown>>();
	readonly claims = new Map<string, Record<string, unknown>>();
	readonly calls: (readonly string[])[] = [];
	readonly stdins: (string | undefined)[] = [];
	failCreate: string | undefined;
	storeOnFailedCreate = false;
	failRollout: string | undefined;
	failExec: string | undefined;
	failDelete: string | undefined;
	failDeleteClaim: string | undefined;
	failGetStatefulSet: string | undefined;
	failGetStatefulSetTimes = Number.POSITIVE_INFINITY;
	#nextUid = 0;

	readonly run: CommandRunner = async (command, stdin) => {
		this.calls.push(command);
		this.stdins.push(stdin);
		return this.#handle(command.slice(3), stdin);
	};

	#handle(args: readonly string[], stdin?: string): { exitCode: number; stdout: string; stderr: string } {
		const verb = args[0];
		if (verb === "get") return this.#get(args);
		if (verb === "create") return this.#create(args, stdin);
		if (verb === "rollout") {
			if (this.failRollout !== undefined) return { exitCode: 1, stdout: "", stderr: this.failRollout };
			return { exitCode: 0, stdout: "", stderr: "" };
		}
		if (verb === "exec") {
			if (this.failExec !== undefined) return { exitCode: 1, stdout: "", stderr: this.failExec };
			return { exitCode: 0, stdout: "", stderr: "" };
		}
		if (verb === "delete") return this.#delete(args, stdin);
		if (verb === "scale") return { exitCode: 0, stdout: "", stderr: "" };
		return { exitCode: 1, stdout: "", stderr: `unexpected kubectl ${args.join(" ")}` };
	}

	#get(args: readonly string[]) {
		const kind = args[1] ?? "";
		if (kind === "statefulset" && args[2] === "-l") {
			return { exitCode: 0, stdout: JSON.stringify({ items: [...this.sets.values()] }), stderr: "" };
		}
		const name = args[2] ?? "";
		if (kind === "statefulset") {
			if (this.failGetStatefulSet !== undefined && this.failGetStatefulSetTimes > 0) {
				this.failGetStatefulSetTimes -= 1;
				return { exitCode: 1, stdout: "", stderr: this.failGetStatefulSet };
			}
			const set = this.sets.get(name);
			return set === undefined
				? { exitCode: 1, stdout: "", stderr: `Error from server (NotFound): statefulsets.apps "${name}" not found` }
				: { exitCode: 0, stdout: JSON.stringify(set), stderr: "" };
		}
		if (kind === "pod") {
			const pod = this.pods.get(name);
			return pod === undefined
				? { exitCode: 1, stdout: "", stderr: `Error from server (NotFound): pods "${name}" not found` }
				: { exitCode: 0, stdout: JSON.stringify(pod), stderr: "" };
		}
		if (kind === "persistentvolumeclaim") {
			const claim = this.claims.get(name);
			return claim === undefined
				? {
						exitCode: 1,
						stdout: "",
						stderr: `Error from server (NotFound): persistentvolumeclaims "${name}" not found`,
					}
				: { exitCode: 0, stdout: JSON.stringify(claim), stderr: "" };
		}
		return { exitCode: 1, stdout: "", stderr: `unexpected kubectl ${args.join(" ")}` };
	}

	#delete(args: readonly string[], stdin?: string) {
		if (this.failDelete !== undefined) return { exitCode: 1, stdout: "", stderr: this.failDelete };
		const rawIndex = args.indexOf("--raw");
		if (rawIndex >= 0) {
			const path = args[rawIndex + 1] ?? "";
			const segments = path.split("/").filter(Boolean);
			const resource = segments.at(-2);
			const name = decodeURIComponent(segments.at(-1) ?? "");
			const collection =
				resource === "statefulsets" ? this.sets : resource === "persistentvolumeclaims" ? this.claims : undefined;
			if (!collection) return { exitCode: 1, stdout: "", stderr: `unexpected raw delete ${path}` };
			if (resource === "persistentvolumeclaims" && this.failDeleteClaim !== undefined)
				return { exitCode: 1, stdout: "", stderr: this.failDeleteClaim };
			const object = collection.get(name);
			if (!object) {
				const kind = resource === "statefulsets" ? "statefulsets.apps" : "persistentvolumeclaims";
				return { exitCode: 1, stdout: "", stderr: `Error from server (NotFound): ${kind} "${name}" not found` };
			}
			const options = parseOptions(stdin);
			const actual = (object.metadata as { uid?: string }).uid;
			const precondition = options.preconditions?.uid;
			if (precondition !== undefined && precondition !== actual) {
				return {
					exitCode: 1,
					stdout: "",
					stderr: `Error from server (Conflict): Precondition failed: UID in precondition: ${precondition}, UID in object meta: ${actual}`,
				};
			}
			collection.delete(name);
			return {
				exitCode: 0,
				stdout: JSON.stringify({ apiVersion: "v1", kind: "Status", status: "Success" }),
				stderr: "",
			};
		}
		for (const target of args.slice(1)) {
			if (target.startsWith("-")) continue;
			const [kind, name] = target.split("/");
			if (kind === "statefulset") this.sets.delete(name ?? "");
			if (kind === "persistentvolumeclaim") this.claims.delete(name ?? "");
		}
		return { exitCode: 0, stdout: "", stderr: "" };
	}

	#create(_args: readonly string[], stdin?: string) {
		const fail = this.failCreate;
		let set: Record<string, unknown> | undefined;
		if (fail === undefined || this.storeOnFailedCreate) {
			const manifest = JSON.parse(stdin ?? "") as Manifest;
			set = this.store(manifest);
		}
		if (fail !== undefined) return { exitCode: 1, stdout: "", stderr: fail };
		return { exitCode: 0, stdout: JSON.stringify(set), stderr: "" };
	}

	store(manifest: unknown): Record<string, unknown> {
		const parsed = manifest as Manifest;
		const uid = `uid-${++this.#nextUid}`;
		const claimUid = `claim-${this.#nextUid}`;
		const name = parsed.metadata.name;
		const set = {
			metadata: { ...parsed.metadata, uid },
			spec: parsed.spec,
			status: { readyReplicas: 1 },
		};
		this.sets.set(name, set);
		const labels = parsed.spec.template.metadata.labels ?? {};
		const templateSpec = parsed.spec.template.spec;
		const claimTemplate = parsed.spec.volumeClaimTemplates?.[0]?.metadata.name ?? "home";
		const claimName = `${claimTemplate}-${name}-0`;
		this.pods.set(`${name}-0`, {
			metadata: {
				name: `${name}-0`,
				labels,
				ownerReferences: [{ kind: "StatefulSet", name, uid, controller: true }],
			},
			spec: {
				automountServiceAccountToken: templateSpec.automountServiceAccountToken,
				serviceAccountName: "default",
				securityContext: templateSpec.securityContext,
				volumes: [{ name: claimTemplate, persistentVolumeClaim: { claimName } }],
				containers: templateSpec.containers ?? [],
			},
		});
		if (!this.claims.has(claimName)) {
			const claimLabels = parsed.spec.volumeClaimTemplates?.[0]?.metadata.labels ?? labels;
			this.claims.set(claimName, {
				metadata: { name: claimName, uid: claimUid, labels: claimLabels },
			});
		}
		return set;
	}
}
