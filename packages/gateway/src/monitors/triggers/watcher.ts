import { lstat, realpath } from "node:fs/promises";
import { dirname, resolve, sep } from "node:path";
import { isCaseInsensitiveVolume, watcherPathKey } from "./watcher-path";

export type WatcherCheckpointEligibility = "armed" | "settled";
export type WatcherFireResult = string | null;

export interface WatcherCheckpointEligibilityStore {
	get(source: string): WatcherCheckpointEligibility | undefined;
	set(updates: Readonly<Record<string, WatcherCheckpointEligibility>>): void;
}

export async function startWatcher(
	root: string,
	allowedRoots: readonly string[],
	fire: (path: string) => WatcherFireResult,
	debounceMs = 100,
	checkpointPaths?: ReadonlySet<string>,
	eligibility?: WatcherCheckpointEligibilityStore,
	caseInsensitiveOverride?: boolean,
): Promise<() => void> {
	const actual = await realpath(root);
	const allowed = await Promise.all(allowedRoots.map((r) => realpath(r)));
	if (!allowed.some((base) => actual === base || actual.startsWith(`${base}${sep}`)))
		throw new Error("watcher root is not allowlisted");
	const caseInsensitive = caseInsensitiveOverride ?? isCaseInsensitiveVolume(actual);
	const actualKey = watcherPathKey(actual, caseInsensitive);
	const checkpointByKey = checkpointPaths
		? new Map([...checkpointPaths].map((path) => [watcherPathKey(path, caseInsensitive), path] as const))
		: undefined;
	const canonicalCheckpoint = (path: string) =>
		resolve(path) === path &&
		watcherPathKey(dirname(path), caseInsensitive) === actualKey &&
		watcherPathKey(path, caseInsensitive) !== actualKey;
	// Record a durable baseline before the listener exists, so files already present at
	// activation stay stale while later creations remain recoverable after a restart.
	if (checkpointPaths && eligibility) {
		const seed: Record<string, WatcherCheckpointEligibility> = {};
		for (const path of checkpointPaths) {
			if (eligibility.get(path) !== undefined) continue;
			let present = false;
			if (canonicalCheckpoint(path)) {
				try {
					await lstat(path);
					present = true;
				} catch {
					present = false;
				}
			}
			seed[path] = present ? "settled" : "armed";
		}
		eligibility.set(seed);
	}
	const timers = new Map<string, ReturnType<typeof setTimeout>>();
	let stopped = false;
	const watcher = (await import("node:fs")).watch(actual, async (_event, filename) => {
		if (!filename) return;
		const eventPath = resolve(actual, filename.toString());
		let path = eventPath;
		if (checkpointPaths) {
			const matched = checkpointByKey?.get(watcherPathKey(eventPath, caseInsensitive));
			if (!matched) return;
			path = matched;
		}
		if (checkpointPaths && eligibility?.get(path) === "settled") return;
		try {
			if ((await lstat(eventPath)).isSymbolicLink()) return;
		} catch {
			return;
		}
		if (stopped) return;
		// Ordinary watchers debounce the whole root; each declared checkpoint is independent.
		const key = checkpointPaths ? path : actual;
		clearTimeout(timers.get(key));
		timers.set(
			key,
			setTimeout(() => {
				timers.delete(key);
				if (stopped) return;
				if (checkpointPaths && eligibility?.get(path) === "settled") return;
				const receipt = fire(path);
				if (checkpointPaths && eligibility && receipt !== null) eligibility.set({ [path]: "settled" });
			}, debounceMs),
		);
	});
	// Reconcile declared checkpoints created while no watcher was listening.
	if (checkpointPaths && eligibility) {
		const recovered: Record<string, WatcherCheckpointEligibility> = {};
		for (const path of checkpointPaths) {
			if (eligibility.get(path) !== "armed" || !canonicalCheckpoint(path)) continue;
			try {
				if ((await lstat(path)).isSymbolicLink()) continue;
			} catch {
				continue;
			}
			if (stopped) break;
			if (fire(path) === null) continue;
			recovered[path] = "settled";
		}
		eligibility.set(recovered);
	}
	return () => {
		stopped = true;
		for (const timer of timers.values()) clearTimeout(timer);
		timers.clear();
		watcher.close();
	};
}
