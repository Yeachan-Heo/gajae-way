import { lstat, readdir, realpath } from "node:fs/promises";
import { basename, dirname, join, resolve, sep } from "node:path";
import { isCaseInsensitiveVolume, watcherPathKey } from "./watcher-path";

export type WatcherCheckpointEligibility = "armed" | "settled" | "refused";
export type WatcherFireResult = string | null | { readonly receipt: string | null; readonly checkpointSource?: string };

function checkpointAdmitted(path: string, result: WatcherFireResult): boolean {
	if (result === null) return false;
	if (typeof result === "string") return true;
	return result.receipt !== null && (result.checkpointSource === undefined || result.checkpointSource === path);
}

function watcherStartupAborted(): Error {
	const error = new Error("watcher startup aborted");
	error.name = "AbortError";
	return error;
}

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
	signal?: AbortSignal,
	untrustedStartup?: (path: string) => void,
): Promise<() => void> {
	const assertActive = () => {
		if (signal?.aborted) throw watcherStartupAborted();
	};
	const actual = await realpath(root);
	const allowed = await Promise.all(allowedRoots.map((r) => realpath(r)));
	if (!allowed.some((base) => actual === base || actual.startsWith(`${base}${sep}`)))
		throw new Error("watcher root is not allowlisted");
	assertActive();
	const caseInsensitive = caseInsensitiveOverride ?? isCaseInsensitiveVolume(actual);
	const actualKey = watcherPathKey(actual, caseInsensitive);
	// Match declared checkpoints by their real parent so a symlinked root spelling
	// (for example macOS /var vs /private/var) still resolves to the watched directory.
	const canonicalByDeclared = new Map<string, string>();
	if (checkpointPaths) {
		for (const declared of checkpointPaths) {
			let canonical = resolve(declared);
			if (watcherPathKey(dirname(canonical), caseInsensitive) !== actualKey) {
				try {
					const parentActual = await realpath(dirname(canonical));
					if (watcherPathKey(parentActual, caseInsensitive) === actualKey)
						canonical = join(parentActual, basename(canonical));
				} catch {
					// Keep the resolved spelling when the parent is not present.
				}
			}
			canonicalByDeclared.set(declared, canonical);
		}
	}
	const canonicalPathFor = (path: string) => canonicalByDeclared.get(path) ?? resolve(path);
	const checkpointByKey = checkpointPaths
		? new Map(
				[...checkpointPaths].map((path) => [watcherPathKey(canonicalPathFor(path), caseInsensitive), path] as const),
			)
		: undefined;
	const canonicalCheckpoint = (path: string) => {
		const canonical = canonicalPathFor(path);
		return (
			resolve(path) === path &&
			watcherPathKey(dirname(canonical), caseInsensitive) === actualKey &&
			watcherPathKey(canonical, caseInsensitive) !== actualKey
		);
	};
	// A forced case-sensitive match must not accept an on-disk entry whose spelling differs,
	// even when the underlying volume folds case (for example APFS/HFS+ on macOS).
	const hasExactDirectoryEntry = async (path: string) => {
		if (caseInsensitive) return true;
		try {
			return (await readdir(dirname(path))).includes(basename(path));
		} catch {
			return false;
		}
	};
	const locateCheckpoint = async (declared: string) => {
		const tryPath = async (candidate: string) => {
			try {
				const stat = await lstat(candidate);
				if (!(await hasExactDirectoryEntry(candidate))) return undefined;
				return { path: candidate, stat };
			} catch {
				return undefined;
			}
		};
		const direct = await tryPath(declared);
		if (direct) return direct;
		const canonical = canonicalPathFor(declared);
		if (canonical !== declared) {
			const canonicalMatch = await tryPath(canonical);
			if (canonicalMatch) return canonicalMatch;
		}
		if (!caseInsensitive) return undefined;
		try {
			const directory = dirname(canonical);
			const targetKey = watcherPathKey(basename(canonical), true);
			for (const entry of await readdir(directory)) {
				if (watcherPathKey(entry, true) !== targetKey) continue;
				const match = await tryPath(join(directory, entry));
				if (match) return match;
			}
		} catch {
			// Missing or unreadable parent means the checkpoint is not present.
		}
		return undefined;
	};
	const fingerprint = (info: Awaited<ReturnType<typeof lstat>> | undefined) =>
		info
			? `${info.dev}:${info.ino}:${info.size}:${info.mtimeMs}:${info.ctimeMs}:${info.isSymbolicLink() ? "l" : "f"}`
			: undefined;
	const baselines = new Map<string, string | undefined>();
	if (checkpointPaths) {
		for (const path of checkpointPaths) {
			const located = await locateCheckpoint(path);
			assertActive();
			baselines.set(path, fingerprint(located?.stat));
		}
	}
	// Record a durable baseline before the listener exists, so files already present at
	// activation stay stale while later creations remain recoverable after a restart.
	if (checkpointPaths && eligibility) {
		const seed: Record<string, WatcherCheckpointEligibility> = {};
		for (const path of checkpointPaths) {
			if (eligibility.get(path) !== undefined) continue;
			let present = false;
			if (canonicalCheckpoint(path)) present = (await locateCheckpoint(path)) !== undefined;
			assertActive();
			seed[path] = present ? "settled" : "armed";
		}
		eligibility.set(seed);
	}
	const checkpointClosed = (path: string) =>
		eligibility !== undefined && eligibility.get(path) !== undefined && eligibility.get(path) !== "armed";
	const timers = new Map<string, ReturnType<typeof setTimeout>>();
	let stopped = false;
	let closed = false;
	let startupSweep: ReturnType<typeof setTimeout> | undefined;
	let watch: { close(): void } | undefined;
	const close = () => {
		if (closed) return;
		closed = true;
		stopped = true;
		if (startupSweep !== undefined) {
			clearTimeout(startupSweep);
			startupSweep = undefined;
		}
		for (const timer of timers.values()) clearTimeout(timer);
		timers.clear();
		watch?.close();
	};
	const schedule = (path: string) => {
		if (stopped) return;
		if (checkpointPaths && checkpointClosed(path)) return;
		// Ordinary watchers debounce the whole root; each declared checkpoint is independent.
		const key = checkpointPaths ? path : actual;
		clearTimeout(timers.get(key));
		timers.set(
			key,
			setTimeout(() => {
				timers.delete(key);
				if (stopped || signal?.aborted) return;
				if (checkpointPaths && checkpointClosed(path)) return;
				const result = fire(path);
				if (checkpointPaths && eligibility && checkpointAdmitted(path, result)) eligibility.set({ [path]: "settled" });
			}, debounceMs),
		);
	};
	// FSEvents on macOS can coalesce several creations into one callback (or omit the
	// filename) and its watcher stream starts asynchronously. Reconcile every declared
	// checkpoint against its activation baseline so missed path events are still delivered.
	const reconcileCheckpoints = async (skip?: string) => {
		if (!checkpointPaths || stopped || signal?.aborted) return;
		const candidates = [...checkpointPaths].filter((path) => path !== skip && !checkpointClosed(path));
		await Promise.all(
			candidates.map(async (path) => {
				const located = await locateCheckpoint(path);
				const next = fingerprint(located?.stat);
				if (stopped || signal?.aborted) return;
				if (next === baselines.get(path)) return;
				baselines.set(path, next);
				if (!located || located.stat.isSymbolicLink()) return;
				schedule(path);
			}),
		);
	};
	watch = (await import("node:fs")).watch(actual, async (_event, filename) => {
		if (stopped || signal?.aborted) return;
		if (!filename) {
			if (checkpointPaths) await reconcileCheckpoints();
			return;
		}
		const eventPath = resolve(actual, filename.toString());
		if (checkpointPaths) {
			const matched = checkpointByKey?.get(watcherPathKey(eventPath, caseInsensitive));
			if (!matched) {
				await reconcileCheckpoints();
				return;
			}
			if (checkpointClosed(matched)) {
				await reconcileCheckpoints(matched);
				return;
			}
			let info: Awaited<ReturnType<typeof lstat>>;
			try {
				info = await lstat(eventPath);
				if (!(await hasExactDirectoryEntry(eventPath))) {
					await reconcileCheckpoints(matched);
					return;
				}
			} catch {
				await reconcileCheckpoints(matched);
				return;
			}
			// FSEvents may replay an event for a file that existed before activation; only a
			// changed fingerprint relative to the activation baseline is a real checkpoint write.
			const next = fingerprint(info);
			if (next === baselines.get(matched)) {
				await reconcileCheckpoints(matched);
				return;
			}
			baselines.set(matched, next);
			if (info.isSymbolicLink()) {
				await reconcileCheckpoints(matched);
				return;
			}
			if (stopped) return;
			schedule(matched);
			await reconcileCheckpoints(matched);
			return;
		}
		try {
			if ((await lstat(eventPath)).isSymbolicLink()) return;
		} catch {
			return;
		}
		if (stopped) return;
		schedule(eventPath);
	});
	// One startup sweep covers creations written before the macOS FSEvents stream
	// started; later reconciliations happen on the watcher's own events.
	startupSweep = checkpointPaths
		? setTimeout(
				() => {
					void reconcileCheckpoints();
				},
				Math.min(Math.max(debounceMs, 100), 250),
			)
		: undefined;
	try {
		// A checkpoint present after downtime has no observed writer provenance. Refuse to
		// admit it as trusted evidence and persist an explicit refusal/obligation instead.
		assertActive();
		if (checkpointPaths && eligibility) {
			for (const path of checkpointPaths) {
				assertActive();
				if (eligibility.get(path) !== "armed" || !canonicalCheckpoint(path)) continue;
				const located = await locateCheckpoint(path);
				assertActive();
				if (stopped) break;
				// The listener is live during startup recovery; a checkpoint that settled or was
				// admitted while this lookup was pending must keep its live state.
				if (eligibility.get(path) !== "armed") continue;
				if (!located || located.stat.isSymbolicLink()) continue;
				untrustedStartup?.(path);
				eligibility.set({ [path]: "refused" });
			}
		}
		assertActive();
		return close;
	} catch (error) {
		close();
		throw error;
	}
}
