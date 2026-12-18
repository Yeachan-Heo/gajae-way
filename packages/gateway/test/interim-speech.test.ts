import { expect, test } from "bun:test";
import { InterimSpeechGate } from "../src/server/interim-speech";

// The real tail/server path is covered in mid-work-steer-delivery.test.ts.

test("two pending steers admit two replies, not subsequent narration", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	gate.notifySteered();
	expect(gate.admit("first response")).toEqual({ deliver: true });
	expect(gate.admit("second response")).toEqual({ deliver: true });
	expect(gate.admit("working")).toEqual({ deliver: false, reason: "narration" });
});

test("empty text is never delivered", () => {
	const gate = new InterimSpeechGate();
	expect(gate.admit("")).toEqual({ deliver: false, reason: "empty" });
	expect(gate.admit("   ")).toEqual({ deliver: false, reason: "empty" });
});

test("an explicit silent answer consumes only one of multiple pending steers", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	gate.notifySteered();
	expect(gate.admit("[SILENT]")).toEqual({ deliver: false, reason: "silent" });
	expect(gate.admit("second response")).toEqual({ deliver: true });
	expect(gate.admit("working")).toEqual({ deliver: false, reason: "narration" });
});

test("restoring a non-reply preserves all pending steer credits", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	gate.notifySteered();
	expect(gate.admit("[REACT:eyes]")).toEqual({ deliver: true });
	gate.restoreAdmission();
	expect(gate.admit("first response")).toEqual({ deliver: true });
	expect(gate.admit("second response")).toEqual({ deliver: true });
	expect(gate.admit("working")).toEqual({ deliver: false, reason: "narration" });
});

test("blank text preserves a pending reply and quoted silence is ordinary speech", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	expect(gate.admit("   ")).toEqual({ deliver: false, reason: "empty" });
	expect(gate.admit("`[SILENT]` is a control token.")).toEqual({ deliver: true });
	expect(gate.admit("[SILENT]")).toEqual({ deliver: false, reason: "narration" });
});

test("without a steer, mid-work assistant text is suppressed as narration", () => {
	const gate = new InterimSpeechGate();
	expect(gate.admit("Now edit write.ts.")).toEqual({ deliver: false, reason: "narration" });
	expect(gate.admit("I found the issue in auth.ts")).toEqual({ deliver: false, reason: "narration" });
});

test("tool steps, inspection narration and bare files leave the next reply available", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	const held = { deliver: false, reason: "narration" } as const;
	expect(gate.admit("A possible lead.", [{ type: "toolCall" }])).toEqual(held);
	expect(gate.admit("로그부터 보겠습니다")).toEqual(held);
	expect(gate.admit("Let me check that.")).toEqual(held);
	expect(gate.admit("MEDIA: /tmp/report.txt")).toEqual(held);
	expect(gate.admit("The logs show an expired certificate.")).toEqual({ deliver: true });
});

test("after notifySteered, the next mid-work finding IS delivered", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	expect(gate.admit("I found the issue in auth.ts")).toEqual({ deliver: true });
});

test("the first text after a steer is delivered, subsequent text without a new steer is suppressed", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	expect(gate.admit("response to steer")).toEqual({ deliver: true });
	// No new steer, so this is suppressed
	expect(gate.admit("more work narration")).toEqual({ deliver: false, reason: "narration" });
	expect(gate.admit("even more work")).toEqual({ deliver: false, reason: "narration" });
});

test("multiple steers reset the state: each steer unlocks one delivery", () => {
	const gate = new InterimSpeechGate();
	// First steer
	gate.notifySteered();
	expect(gate.admit("first response")).toEqual({ deliver: true });
	expect(gate.admit("not delivered")).toEqual({ deliver: false, reason: "narration" });
	// Second steer
	gate.notifySteered();
	expect(gate.admit("second response")).toEqual({ deliver: true });
	expect(gate.admit("not delivered again")).toEqual({ deliver: false, reason: "narration" });
});

test("reaction-prefixed work narration leaves the pending steer credit for the next answer", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	expect(gate.admit("[REACT:eyes] I'm checking the logs.")).toEqual({ deliver: false, reason: "narration" });
	expect(gate.admit("The certificate expired yesterday.")).toEqual({ deliver: true });
});

test("colon-linked results after a work-intent prefix are delivered, not suppressed", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	expect(gate.admit("I'll test the event: the actor drops it because the event ID was replayed.")).toEqual({
		deliver: true,
	});
});

test("trace and follow narration leave the pending steer credit for the next answer", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	expect(gate.admit("I'll trace the call chain now.")).toEqual({ deliver: false, reason: "narration" });
	expect(gate.admit("Following the reference into the actor.")).toEqual({ deliver: false, reason: "narration" });
	expect(gate.admit("The duplicate is dropped.")).toEqual({ deliver: true });
});

test("imperative answers to a verified human steer are delivered, not treated as narration", () => {
	const gate = new InterimSpeechGate();
	gate.notifySteered();
	expect(gate.admit("Run `bun test packages`.")).toEqual({ deliver: true });
	gate.notifySteered();
	expect(gate.admit("Update the timeout to 30 seconds.")).toEqual({ deliver: true });
});
