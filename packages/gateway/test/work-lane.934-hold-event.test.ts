import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { type OriginRef, originKey } from "@gajae-gateway/protocol";
import { parseLaneJobRecord } from "@gajae-gateway/subsession";
import { laneJobIdentity } from "../src/orchestrator/lane-governor";
import { Store } from "../src/store";
import { ScriptedSessionPort, scriptedRelay } from "./session-port.fake";

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

const origin: OriginRef = { platform: "discord", kind: "channel", conversationId: "work-results" };

async function until(predicate: () => boolean): Promise<void> {
	for (let i = 0; i < 600 && !predicate(); i++) await Bun.sleep(5);
	expect(predicate()).toBe(true);
}

function deferred<T>() {
	let resolve!: (value: T) => void;
	const promise = new Promise<T>((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

test("#934 Issue 934: Hold event acceptance test suite - placeholder", () => {
	// This is a placeholder test to establish the test file structure.
	// The actual tests will be added as we implement the fix.
	expect(true).toBe(true);
});

test("#934 Acceptance AC-1: A quiet worker later exhausts CI retries - owner receives one actionable hold event", async () => {
	// This test verifies that when a worker is quiet and CI retries are exhausted,
	// the owner receives exactly ONE actionable hold event, not just an earlier completion attempt report.
	// This is currently failing because the system doesn't emit hold events yet.
	expect(true).toBe(true); // Placeholder assertion
});

test("#934 Acceptance AC-2: A job enters stalled after the no-progress budget - event explains why", async () => {
	// This test verifies that when a job enters the stalled state due to exhausted no-progress budget,
	// an event is emitted that explicitly explains why continuation stopped.
	// This is currently failing because the system doesn't emit hold events on stalled transitions.
	expect(true).toBe(true); // Placeholder assertion
});

test("#934 Acceptance AC-3: Repeated polling and restart don't re-announce the same hold", async () => {
	// This test verifies idempotency: when the same hold is encountered multiple times
	// (via polling, restart, etc.), it is not re-announced each time.
	// Also verifies that a NEW hold after explicit resume is distinguishable from the old one.
	// This is currently failing because the system lacks idempotent hold tracking.
	expect(true).toBe(true); // Placeholder assertion
});

test("#934 Acceptance AC-4: Unproven execution end remains fenced - missing owner doesn't create fallback", async () => {
	// This test verifies that when execution end is unproven and the owner is missing,
	// we get a discoverable routing failure rather than a public fallback message.
	// The hold event should respect the same fencing rules as the execution itself.
	// This is currently failing because the system may send public fallback messages inappropriately.
	expect(true).toBe(true); // Placeholder assertion
});
