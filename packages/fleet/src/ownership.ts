import { mkdir } from "node:fs/promises";
import { dirname, join } from "node:path";
import { type FileLock, tryLockFile } from "@gajae-gateway/home";
import type { KubeOwnershipStore, OwnedGajae } from "./kube";
import { readJson, writeJson } from "./private-file";

type PlaceRecords = Readonly<Record<string, OwnedGajae>>;
type OwnershipRecords = Readonly<Record<string, PlaceRecords>>;

const LOCK_WAIT_MS = 10;
const LOCK_ATTEMPTS = 500;

function isOwned(value: unknown): value is OwnedGajae {
	if (value === null || typeof value !== "object") return false;
	const record = value as Record<string, unknown>;
	return (
		typeof record.attempt === "string" &&
		record.attempt.length > 0 &&
		(record.uid === undefined || typeof record.uid === "string") &&
		(record.image === undefined || typeof record.image === "string") &&
		(record.claimUid === undefined || typeof record.claimUid === "string")
	);
}

function validFile(value: unknown, path: string): OwnershipRecords {
	if (value === undefined) return {};
	if (value === null || typeof value !== "object" || Array.isArray(value))
		throw new Error(`invalid ownership file: ${path}`);
	for (const place of Object.values(value as Record<string, unknown>)) {
		if (place === null || typeof place !== "object" || Array.isArray(place))
			throw new Error(`invalid ownership file: ${path}`);
		for (const record of Object.values(place as Record<string, unknown>))
			if (!isOwned(record)) throw new Error(`invalid ownership file: ${path}`);
	}
	return value as OwnershipRecords;
}

/** Remembers every gajae this installation created, so a reused name is never mistaken for it. */
export class FileOwnership {
	readonly #path: string;
	readonly #lockPath: string;
	#queue: Promise<unknown> = Promise.resolve();

	constructor(placesPath: string) {
		this.#path = join(dirname(placesPath), "ownership.json");
		this.#lockPath = `${this.#path}.lock`;
	}

	forPlace(place: string): KubeOwnershipStore {
		const update: KubeOwnershipStore["update"] = (name, change) =>
			this.#exclusive(() =>
				this.#withLock(async () => {
					const records = await this.#read();
					const current = records[place]?.[name];
					const next = change(current);
					if (next === current) return;
					const nextPlace = { ...(records[place] ?? {}) };
					if (next === undefined) delete nextPlace[name];
					else nextPlace[name] = next;
					await this.#write({ ...records, [place]: nextPlace });
				}),
			);
		return {
			get: (name) => this.#exclusive(() => this.#withLock(async () => (await this.#read())[place]?.[name])),
			update,
			set: (name, record) => update(name, () => record),
			delete: (name) => update(name, () => undefined),
		};
	}

	async #withLock<T>(operation: () => Promise<T>): Promise<T> {
		const lock = await this.#acquire();
		try {
			return await operation();
		} finally {
			await lock.release();
		}
	}

	/** A kernel lock, so a crashed process never leaves the file locked. */
	async #acquire(): Promise<FileLock> {
		await mkdir(dirname(this.#lockPath), { recursive: true, mode: 0o700 });
		for (let attempt = 0; attempt < LOCK_ATTEMPTS; attempt++) {
			const lock = await tryLockFile(this.#lockPath);
			if (lock) return lock;
			await Bun.sleep(LOCK_WAIT_MS);
		}
		throw new Error("the ownership file is locked by another process");
	}

	async #read(): Promise<OwnershipRecords> {
		let parsed: unknown;
		try {
			parsed = await readJson(this.#path);
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === "ENOENT") return {};
			throw error;
		}
		return validFile(parsed, this.#path);
	}

	async #write(records: OwnershipRecords): Promise<void> {
		await writeJson(this.#path, records);
	}

	#exclusive<T>(operation: () => Promise<T>): Promise<T> {
		const run = this.#queue.then(operation);
		this.#queue = run.catch(() => undefined);
		return run;
	}
}
