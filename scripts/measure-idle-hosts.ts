import { readFile } from "node:fs/promises";

/** Read-only Linux sampling. A snapshot-idle host is NOT proven safe to reclaim. */
export function idlePids(snapshot: unknown): number[] {
	const value = snapshot as { ok?: boolean; result?: { sessions?: unknown } } | null;
	if (value?.ok !== true || !Array.isArray(value.result?.sessions))
		throw new Error("successful session-list snapshot required");
	const pids = new Set<number>();
	for (const row of value.result.sessions) {
		if (row?.live === true && row.activity?.state === "idle" && Number.isSafeInteger(row.pid) && row.pid > 1)
			pids.add(row.pid);
	}
	if (pids.size > 64) throw new Error("sample exceeds 64-host read budget");
	return [...pids];
}

export function parseMemory(text: string): { pssMiB: number; privateMiB: number } {
	const read = (key: string) => {
		const match = new RegExp(`^${key}:\\s+(\\d+) kB$`, "m").exec(text);
		if (!match) throw new Error("incomplete memory evidence");
		return Number(match[1]) / 1024;
	};
	return { pssMiB: read("Pss"), privateMiB: read("Private_Clean") + read("Private_Dirty") };
}

export function parseCpu(text: string): { ticks: number; start: string } {
	const fields = text
		.slice(text.lastIndexOf(")") + 1)
		.trim()
		.split(/\s+/);
	if (![fields[11], fields[12], fields[19]].every((field) => field !== undefined && /^\d+$/.test(field)))
		throw new Error("incomplete process evidence");
	const start = fields[19];
	if (start === undefined) throw new Error("missing process identity");
	return { ticks: Number(fields[11]) + Number(fields[12]), start };
}

export function summarize(values: number[]): { min: number; median: number; max: number; total: number } {
	if (!values.length || values.some((value) => !Number.isFinite(value) || value < 0))
		throw new Error("finite non-negative measurements required");
	const sorted = [...values].sort((a, b) => a - b);
	const middle = Math.floor(sorted.length / 2);
	const min = sorted[0];
	const max = sorted.at(-1);
	const upper = sorted[middle];
	const lower = sorted[Math.floor((sorted.length - 1) / 2)];
	if (min === undefined || max === undefined || upper === undefined || lower === undefined)
		throw new Error("missing aggregate evidence");
	return {
		min,
		median: (upper + lower) / 2,
		max,
		total: sorted.reduce((a, b) => a + b, 0),
	};
}

async function sample(pid: number) {
	try {
		const before = parseCpu(await readFile(`/proc/${pid}/stat`, "utf8"));
		const memory = parseMemory(await readFile(`/proc/${pid}/smaps_rollup`, "utf8"));
		const after = parseCpu(await readFile(`/proc/${pid}/stat`, "utf8"));
		if (before.start !== after.start) return undefined;
		return { ...memory, ...after };
	} catch {
		return undefined;
	}
}

if (import.meta.main) {
	const [snapshotPath, ticksPerSecondRaw] = Bun.argv.slice(2);
	const ticksPerSecond = Number(ticksPerSecondRaw);
	if (!snapshotPath || !Number.isSafeInteger(ticksPerSecond) || ticksPerSecond <= 0)
		throw new Error("usage: bun scripts/measure-idle-hosts.ts SNAPSHOT_JSON CLK_TCK");
	const pids = idlePids(JSON.parse(await readFile(snapshotPath, "utf8")));
	const initial = new Map<number, NonNullable<Awaited<ReturnType<typeof sample>>>>();
	for (const pid of pids) {
		const value = await sample(pid);
		if (value) initial.set(pid, value);
	}
	const started = performance.now();
	const samples = [];
	for (const targetMs of [1000, 5000, 15000]) {
		await Bun.sleep(Math.max(0, targetMs - (performance.now() - started)));
		const rows = [];
		for (const [pid, before] of initial) {
			const after = await sample(pid);
			if (after && before.start === after.start && after.ticks >= before.ticks)
				rows.push({ ...after, cpuSeconds: (after.ticks - before.ticks) / ticksPerSecond });
		}
		samples.push({
			windowSeconds: (performance.now() - started) / 1000,
			count: rows.length,
			excluded: pids.length - rows.length,
			...(rows.length
				? {
						pssMiB: summarize(rows.map((row) => row.pssMiB)),
						privateMiB: summarize(rows.map((row) => row.privateMiB)),
						cpuSeconds: summarize(rows.map((row) => row.cpuSeconds)),
					}
				: {}),
		});
	}
	console.log(
		JSON.stringify(
			{
				label: "measured, single host; idle only at initial snapshot, not proven continuously idle or monitor-only",
				samples,
			},
			null,
			2,
		),
	);
}
