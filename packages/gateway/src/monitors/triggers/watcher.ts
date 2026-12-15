import { lstat, realpath } from "node:fs/promises";
import { resolve, sep } from "node:path";

export async function startWatcher(
	root: string,
	allowedRoots: readonly string[],
	fire: (path: string) => void,
	debounceMs = 100,
	checkpointPaths?: ReadonlySet<string>,
): Promise<() => void> {
	const actual = await realpath(root);
	const allowed = await Promise.all(allowedRoots.map((r) => realpath(r)));
	if (!allowed.some((base) => actual === base || actual.startsWith(`${base}${sep}`)))
		throw new Error("watcher root is not allowlisted");
	const timers = new Map<string, ReturnType<typeof setTimeout>>();
	let stopped = false;
	const watcher = (await import("node:fs")).watch(actual, async (_event, filename) => {
		if (!filename) return;
		const path = resolve(actual, filename.toString());
		if (checkpointPaths && !checkpointPaths.has(path)) return;
		try {
			if ((await lstat(path)).isSymbolicLink()) return;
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
				fire(path);
			}, debounceMs),
		);
	});
	return () => {
		stopped = true;
		for (const timer of timers.values()) clearTimeout(timer);
		timers.clear();
		watcher.close();
	};
}
