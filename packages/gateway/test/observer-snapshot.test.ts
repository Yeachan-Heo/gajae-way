import { expect, test } from "bun:test";
import { sampleAggregateRssBytes } from "../bench/observer-rss";
import { MAX_SNAPSHOT_BYTES, parseObserverSnapshot } from "../src/orchestrator/observer-snapshot";

const inactive = {
	sessionId: "idle",
	live: false,
	deleted: false,
	ambiguous: false,
	activity: { state: "idle", at: 1 },
	hostIncarnation: "incarnation",
	endpointGeneration: 1,
	indexSeq: 2,
};
const envelope = (sessions: unknown[], extra = {}) =>
	JSON.stringify({
		ok: true,
		result: { version: 2, source: "broker", scope: "all", indexSeq: 2, sessions, warnings: [], ...extra },
	});

test("snapshot is only a discovery hint for present unambiguous inactive rows", () => {
	const result = parseObserverSnapshot(envelope([inactive]));
	expect(result?.has("idle")).toBe(true);
	expect(result?.get("idle")).toBe(1);
	expect(result?.has("missing")).toBe(false);
	for (const patch of [
		{ live: true },
		{ ambiguous: true },
		{ ambiguous: "true" },
		{ indexSeq: -1 },
		{ deleted: true },
		{ terminalUncertain: true },
		{ terminalUncertain: 1 },
		{ activity: { state: "active", at: 1 } },
		{ activity: { state: "idle", at: 0 } },
		{ activity: { state: "idle", at: "1" } },
		{ hostIncarnation: undefined },
	]) {
		expect(parseObserverSnapshot(envelope([{ ...inactive, ...patch }]))?.has("idle")).toBe(false);
	}
});

test("incomplete pagination, warnings, duplicate IDs and malformed envelopes are unknown", () => {
	for (const extra of [
		{ complete: false },
		{ complete: "false" },
		{ continuationCursor: "next" },
		{ warnings: ["probe_unavailable"] },
		{ page: { complete: false } },
		{ version: 99 },
		{ indexSeq: undefined },
	]) {
		expect(parseObserverSnapshot(envelope([inactive], extra))).toBeUndefined();
	}
	expect(parseObserverSnapshot(envelope([inactive, inactive]))).toBeUndefined();
	expect(parseObserverSnapshot(envelope([{ live: false }]))).toBeUndefined();
	expect(parseObserverSnapshot('{"ok":false,"error":{"code":"endpoint_stale"}}')).toBeUndefined();
	expect(parseObserverSnapshot("not json")).toBeUndefined();
});

test("snapshots above the byte ceiling are rejected before JSON parsing", () => {
	const oversized = `${envelope([inactive])}${" \n".repeat(MAX_SNAPSHOT_BYTES)}`;
	expect(parseObserverSnapshot(oversized)).toBeUndefined();
});

test("aggregate RSS sampling is explicitly unavailable on unsupported platforms", async () => {
	expect(await sampleAggregateRssBytes([process.pid], "darwin")).toBeNull();
	expect(await sampleAggregateRssBytes([process.pid], "win32")).toBeNull();
	if (process.platform === "linux") expect(await sampleAggregateRssBytes([process.pid], "linux")).toBeGreaterThan(0);
});
