import { expect, test } from "bun:test";
import { idlePids, parseCpu, parseMemory, summarize } from "./measure-idle-hosts";

test("only unique live snapshot-idle process IDs are sampled", () => {
	expect(
		idlePids({
			ok: true,
			result: {
				sessions: [
					{ live: true, pid: 100, activity: { state: "idle" } },
					{ live: true, pid: 100, activity: { state: "idle" } },
					{ live: false, pid: 101, activity: { state: "idle" } },
					{ live: true, pid: 102, activity: { state: "running" } },
					{ live: true, pid: 1, activity: { state: "idle" } },
					{ live: true, pid: 103 },
				],
			},
		}),
	).toEqual([100]);
});

test("malformed or failed snapshots cannot supply idle evidence", () => {
	for (const value of [null, {}, { ok: false }, { ok: true, result: { sessions: {} } }]) {
		expect(() => idlePids(value)).toThrow();
	}
});

test("memory uses PSS and private pages, not RSS as a proxy", () => {
	expect(parseMemory("Pss: 2048 kB\nRss: 4096 kB\nPrivate_Clean: 512 kB\nPrivate_Dirty: 1024 kB\n")).toEqual({
		pssMiB: 2,
		privateMiB: 1.5,
	});
});

test("missing memory evidence is not zero resident memory", () => {
	expect(() => parseMemory("Rss: 4096 kB\n")).toThrow();
});

test("CPU parser handles spaces and closing parentheses in process names", () => {
	const fields = Array.from({ length: 20 }, () => "0");
	fields[0] = "S";
	fields[11] = "123";
	fields[12] = "45";
	fields[19] = "999";
	expect(parseCpu(`123 (name ) with spaces) ${fields.join(" ")}`)).toEqual({ ticks: 168, start: "999" });
	expect(() => parseCpu("invalid")).toThrow();
});

test("empty and non-finite measurements cannot become a zero-cost claim", () => {
	expect(() => summarize([])).toThrow();
	expect(() => summarize([Number.NaN])).toThrow();
	expect(() => summarize([-1])).toThrow();
});

test("aggregate median is independent of order and includes both middle values", () => {
	expect(summarize([8, 2, 6, 4])).toEqual({ min: 2, median: 5, max: 8, total: 20 });
	expect(summarize([3])).toEqual({ min: 3, median: 3, max: 3, total: 3 });
});
