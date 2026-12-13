import { Database } from "bun:sqlite";
import { describe, expect, spyOn, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	ChangeDrivenMonitor,
	type ChangeObservation,
	type ProducerResult,
	submitWebhook,
} from "../../../scripts/change-driven-monitor";
import { startWebhook } from "../src/monitors/triggers/webhook";

function eventId(result: ProducerResult): string {
	if (!result.id) throw new Error("expected producer event ID");
	return result.id;
}
const proof = (revision = "r1"): ChangeObservation => ({
	kind: "complete",
	revision,
	proofRef: `source:${revision}`,
	coverage: "all-inputs",
	pendingDecision: false,
	dueFollowUp: false,
	timeDependent: false,
	coverageGap: false,
});
const setup = () => {
	const db = new Database(":memory:");
	const producer = new ChangeDrivenMonitor(db);
	const sent: unknown[] = [];
	const send = async (payload: unknown) => {
		sent.push(payload);
	};
	return { db, producer, sent, send };
};
describe("change-driven webhook producer", () => {
	test("unchanged proof skips only after processed receipt and records every observation", async () => {
		const { producer, sent, send } = setup();
		const first = await producer.run(async () => proof(), send);
		producer.confirmProcessed(eventId(first), "receipt:1");
		for (let i = 0; i < 3; i++) expect((await producer.run(async () => proof(), send)).outcome).toBe("unchanged");
		expect(sent).toHaveLength(1);
		expect(producer.observations().filter((row) => row.outcome === "unchanged")).toHaveLength(3);
		expect(producer.observations().at(-1)?.proof_ref).toBe("source:r1");
	});
	test("concurrent checks coalesce identical pending revision without dropping distinct revisions", async () => {
		const { producer, sent, send } = setup();
		await Promise.all([
			producer.run(async () => proof(), send),
			producer.run(async () => proof(), send),
			producer.run(async () => proof("r2"), send),
		]);
		expect(sent).toHaveLength(2);
		expect(producer.checkpoint()).toBeNull();
	});
	test.each([
		"pendingDecision",
		"dueFollowUp",
		"timeDependent",
		"coverageGap",
	] as const)("%s defeats unchanged proof", async (key) => {
		const { producer, sent, send } = setup();
		const first = await producer.run(async () => proof(), send);
		producer.confirmProcessed(eventId(first), "receipt:1");
		const check = async () => ({ ...proof(), [key]: true });
		const followUp = await producer.run(check, send);
		expect(followUp.outcome).toBe("accepted");
		for (const repeat of [check, async () => proof()]) {
			expect(await producer.run(repeat, send)).toMatchObject({ outcome: "pending", id: eventId(followUp) });
		}
		expect(() => producer.confirmNotAdmitted(eventId(followUp), "invalid")).toThrow("uncertain");
		expect(sent).toHaveLength(2);
	});
	test.each([
		"unavailable",
		"partial-pages",
		"invalid-cursor",
		"auth-failed",
		"timeout",
	])("unknown %s runs normally and is visible", async (reason) => {
		const { producer, sent, send } = setup();
		const first = await producer.run(async () => proof(), send);
		producer.confirmProcessed(eventId(first), "receipt:1");
		await producer.run(async () => ({ kind: "unknown", reason }), send);
		expect(sent).toHaveLength(2);
		expect(producer.observations().at(-1)?.reason).toBe(reason);
		expect(producer.checkpoint()).toBe("r1");
	});
	test("exceptions and malformed partial proof cannot skip", async () => {
		const { producer, sent, send } = setup();
		const first = await producer.run(async () => proof(), send);
		producer.confirmProcessed(eventId(first), "receipt:1");
		await producer.run(async () => {
			throw new Error("secret must not be logged");
		}, send);
		await producer.run(async () => ({ kind: "complete", revision: "r1" }) as ChangeObservation, send);
		expect(sent).toHaveLength(3);
		expect(JSON.stringify(producer.observations())).not.toContain("secret");
	});
	test("malformed unknown reason is safe for SQLite and webhook evaluation", async () => {
		const { producer, sent, send } = setup();
		const malformed = { kind: "unknown", reason: { code: "timeout" } };
		await producer.run(async () => malformed as unknown as ChangeObservation, send);
		expect(producer.observations()[0]?.reason).toBe("invalid-proof");
		expect(sent[0]).toMatchObject({ reason: "invalid-proof" });
	});
	test("webhook rejects insecure destinations before fetch", async () => {
		const request = spyOn(globalThis, "fetch").mockResolvedValue(new Response(null, { status: 202 }));
		try {
			for (const url of ["http://example.org", "http://127.0.0.1.example.org", "ftp://localhost"]) {
				await expect(submitWebhook(url, "test", {})).rejects.toThrow("HTTPS");
			}
			expect(request).not.toHaveBeenCalled();
			for (const url of ["https://example.org", "http://localhost", "http://[::1]"]) {
				await submitWebhook(url, "test", {});
			}
			expect(request).toHaveBeenCalledTimes(3);
		} finally {
			request.mockRestore();
		}
	});
	test("a verified receipt racing the HTTP response remains processed", async () => {
		const { producer, send } = setup();
		await producer.run(
			async () => proof(),
			async () => {
				const item = producer.outbox()[0];
				if (!item) throw new Error("missing outbox item");
				producer.confirmProcessed(item.id, "verified-before-response");
			},
		);
		expect(producer.outbox()[0]?.state).toBe("processed");
		expect((await producer.run(async () => proof(), send)).outcome).toBe("unchanged");
	});
	test("uncertain handoff never advances checkpoint or automatically replays on reopen", async () => {
		const { db, producer, sent, send } = setup();
		const result = await producer.run(
			async () => proof(),
			async () => {
				throw new Error("lost response");
			},
		);
		expect(result.outcome).toBe("uncertain");
		const reopened = new ChangeDrivenMonitor(db);
		expect(reopened.checkpoint()).toBeNull();
		expect(reopened.outbox()[0]?.state).toBe("uncertain");
		expect(sent).toHaveLength(0);
		expect(await reopened.run(async () => proof(), send)).toMatchObject({ outcome: "pending", id: eventId(result) });
		expect(sent).toHaveLength(0);
		expect(reopened.outbox()).toHaveLength(1);
		expect(() => reopened.confirmNotAdmitted(eventId(result), " ")).toThrow("evidence");
		reopened.confirmNotAdmitted(eventId(result), "audit:rejected");
		expect(reopened.checkpoint()).toBeNull();
		expect(() => reopened.confirmProcessed(eventId(result), "conflict")).toThrow("conflict");
		const retry = await reopened.run(async () => proof(), send);
		expect(sent).toHaveLength(1);
		reopened.confirmProcessed(eventId(retry), "receipt:retry");
		expect((await reopened.run(async () => proof(), send)).outcome).toBe("unchanged");
	});
	test("out-of-order completion cannot roll checkpoint backward; unresolved backlog prevents skip", async () => {
		const { producer, sent, send } = setup();
		const a = await producer.run(async () => proof(), send);
		const b = await producer.run(async () => proof("r2"), send);
		producer.confirmProcessed(eventId(b), "receipt:b");
		await producer.run(async () => proof("r2"), send);
		expect(sent).toHaveLength(3);
		producer.confirmProcessed(eventId(a), "receipt:a");
		expect(producer.checkpoint()).toBe("r2");
	});
	test("real webhook admits change once and unchanged checks bypass ingress", async () => {
		let starts = 0;
		const server = startWebhook({
			port: 0,
			monitors: () => [
				{ monitorId: "m", route: "change", eventType: "change", auth: { kind: "bearer", secret: "test" } },
			],
			submit: () => {
				starts++;
				return "event";
			},
		});
		try {
			const { producer } = setup();
			const url = `http://127.0.0.1:${server.port}/hook/change`;
			const send = (payload: unknown) => submitWebhook(url, "test", payload);
			const changed = await producer.run(async () => proof(), send);
			expect(changed.outcome).toBe("accepted");
			producer.confirmProcessed(eventId(changed), "verified-result");
			await producer.run(async () => proof(), send);
			expect(starts).toBe(1);
			const failed = await producer.run(
				async () => proof("r2"),
				(payload) => submitWebhook(url, "wrong", payload),
			);
			expect(failed.outcome).toBe("uncertain");
			expect(producer.checkpoint()).toBe("r1");
		} finally {
			server.stop(true);
		}
	});
	test("disk reopen marks interrupted sends uncertain and preserves proof and checkpoint", async () => {
		const directory = mkdtempSync(join(tmpdir(), "producer-test-"));
		const path = join(directory, "producer.sqlite");
		let db = new Database(path);
		try {
			const producer = new ChangeDrivenMonitor(db);
			const a = await producer.run(
				async () => proof(),
				async () => {},
			);
			producer.confirmProcessed(eventId(a), "receipt:a");
			const b = await producer.run(
				async () => proof("r2"),
				async () => {},
			);
			db.query("UPDATE producer_outbox SET state = 'sending' WHERE id = ?").run(eventId(b));
			db.query("UPDATE producer_observations SET outcome = 'sending' WHERE revision = 'r2'").run();
			db.close();
			db = new Database(path);
			const reopened = new ChangeDrivenMonitor(db);
			expect(reopened.checkpoint()).toBe("r1");
			expect(reopened.outbox().at(-1)?.state).toBe("uncertain");
			expect(reopened.observations().at(-1)?.outcome).toBe("uncertain");
			expect(reopened.observations().at(-1)?.proof_ref).toBe("source:r2");
			expect(
				await reopened.run(
					async () => proof("r2"),
					async () => {},
				),
			).toMatchObject({
				outcome: "pending",
				id: eventId(b),
			});
			expect(() => reopened.confirmProcessed(eventId(a), "conflicting")).toThrow("conflict");
		} finally {
			db.close();
			rmSync(directory, { recursive: true, force: true });
		}
	});
});
