import { randomUUID } from "node:crypto";
import { readJson, writeJson } from "./private-file";

/**
 * What a vault entry connects a gajae to: a chat platform, or a custom model API.
 * Engine logins are not kept here: each gajae holds its own, since a shared one
 * gets revoked.
 */
export const CREDENTIAL_KINDS = ["slack", "discord", "telegram", "api", "slack-setup"] as const;
export type CredentialKind = (typeof CREDENTIAL_KINDS)[number];

/** Everything about an entry except its secret; safe to list and to send to the UI. */
export interface VaultEntry {
	readonly id: string;
	readonly kind: CredentialKind;
	readonly label: string;
	readonly createdAt: string;
	/** The gajae (`place/name`) this credential was approved for, when known. */
	readonly gajae?: string;
	/** True while a credential saved for `gajae` has not yet been delivered to it. */
	readonly pending?: boolean;
}

export interface VaultMetadataPatch {
	readonly id: string;
	readonly gajae?: string | null;
	readonly pending?: boolean;
}

/** The OS credential store. `Bun.secrets` satisfies it. */
export interface SecretStore {
	get(key: { service: string; name: string }): Promise<string | null>;
	set(key: { service: string; name: string; value: string }): Promise<void>;
	delete(key: { service: string; name: string }): Promise<boolean>;
}

const SERVICE = "dev.gajaeway.vault";
const LABEL_MAX = 80;

function isEntry(value: unknown): value is VaultEntry {
	if (value === null || typeof value !== "object") return false;
	const entry = value as Record<string, unknown>;
	return (
		typeof entry.id === "string" &&
		typeof entry.label === "string" &&
		typeof entry.createdAt === "string" &&
		(entry.gajae === undefined || typeof entry.gajae === "string") &&
		(entry.pending === undefined || typeof entry.pending === "boolean") &&
		(CREDENTIAL_KINDS as readonly unknown[]).includes(entry.kind)
	);
}

/**
 * Secrets live only in the OS credential store. The store cannot be enumerated,
 * so `indexPath` records which entries exist, without any secret material.
 */
export class Vault {
	#queue: Promise<unknown> = Promise.resolve();

	constructor(
		readonly indexPath: string,
		readonly store: SecretStore = Bun.secrets,
	) {}

	async list(): Promise<readonly VaultEntry[]> {
		const parsed = (await readJson(this.indexPath)) ?? [];
		if (!Array.isArray(parsed) || !parsed.every(isEntry)) throw new Error(`invalid vault index: ${this.indexPath}`);
		return parsed;
	}

	add(
		kind: CredentialKind,
		label: string,
		secret: string,
		association?: { readonly gajae?: string; readonly pending?: boolean },
	): Promise<VaultEntry> {
		return this.#exclusive(async () => {
			const name = label.trim();
			if (!name || name.length > LABEL_MAX) throw new Error(`label must be 1-${LABEL_MAX} characters`);
			if (!secret) throw new Error("secret must not be empty");
			const owner = association?.gajae?.trim();
			if (association?.gajae !== undefined && !owner) throw new Error("gajae must not be empty");
			const entries = await this.list();
			if (entries.some((entry) => entry.kind === kind && entry.label === name))
				throw new Error(`${kind} already has a credential labelled ${name}`);
			const entry: VaultEntry = {
				id: randomUUID(),
				kind,
				label: name,
				createdAt: new Date().toISOString(),
				...(owner ? { gajae: owner } : {}),
				...(association?.pending ? { pending: true } : {}),
			};
			// Listed first: a crash in between leaves an entry that can be removed, whereas
			// an unlisted secret could never be found again.
			await writeJson(this.indexPath, [...entries, entry]);
			try {
				await this.store.set({ service: SERVICE, name: entry.id, value: secret });
			} catch (error) {
				await writeJson(this.indexPath, entries);
				throw error;
			}
			return entry;
		});
	}

	async reveal(id: string): Promise<{ readonly entry: VaultEntry; readonly secret: string }> {
		const entry = (await this.list()).find((candidate) => candidate.id === id);
		if (!entry) throw new Error(`no such credential: ${id}`);
		const secret = await this.store.get({ service: SERVICE, name: id });
		if (secret === null) throw new Error(`${entry.kind} credential ${entry.label} is missing from the OS keychain`);
		return { entry, secret };
	}

	/** Swaps the secret of an entry whose issuer replaces it on every use. */
	async replace(id: string, secret: string): Promise<void> {
		await this.reveal(id);
		await this.store.set({ service: SERVICE, name: id, value: secret });
	}

	/** Changes non-secret metadata atomically; `gajae: null` detaches the entry from any gajae. */
	updateMany(patches: readonly VaultMetadataPatch[]): Promise<readonly VaultEntry[]> {
		return this.#exclusive(async () => {
			const entries = await this.list();
			const pendingPatches = new Map(patches.map((patch) => [patch.id, patch]));
			if (pendingPatches.size !== patches.length) throw new Error("duplicate credential update");
			const changed: VaultEntry[] = [];
			const updated = entries.map((current) => {
				const patch = pendingPatches.get(current.id);
				if (!patch) return current;
				pendingPatches.delete(current.id);
				const gajae = patch.gajae === undefined ? current.gajae : patch.gajae === null ? undefined : patch.gajae.trim();
				if (patch.gajae !== undefined && patch.gajae !== null && !gajae) throw new Error("gajae must not be empty");
				const pending = patch.pending ?? current.pending;
				const next: VaultEntry = {
					id: current.id,
					kind: current.kind,
					label: current.label,
					createdAt: current.createdAt,
					...(gajae ? { gajae } : {}),
					...(pending ? { pending: true } : {}),
				};
				changed.push(next);
				return next;
			});
			if (pendingPatches.size > 0) throw new Error(`no such credential: ${pendingPatches.keys().next().value}`);
			if (changed.length > 0) await writeJson(this.indexPath, updated);
			return changed;
		});
	}

	/** Changes non-secret metadata on one entry; `gajae: null` detaches it from any gajae. */
	async update(id: string, patch: Omit<VaultMetadataPatch, "id">): Promise<VaultEntry> {
		const [updated] = await this.updateMany([{ id, ...patch }]);
		if (!updated) throw new Error(`no such credential: ${id}`);
		return updated;
	}

	remove(id: string): Promise<void> {
		return this.#exclusive(async () => {
			const entries = await this.list();
			if (!entries.some((entry) => entry.id === id)) throw new Error(`no such credential: ${id}`);
			// Secret first: a failure here keeps the entry listed, so removal can be retried.
			await this.store.delete({ service: SERVICE, name: id });
			await writeJson(
				this.indexPath,
				entries.filter((entry) => entry.id !== id),
			);
		});
	}

	/** Serializes read-modify-write cycles on the index within this process. */
	#exclusive<T>(operation: () => Promise<T>): Promise<T> {
		const run = this.#queue.then(operation);
		this.#queue = run.catch(() => undefined);
		return run;
	}
}
