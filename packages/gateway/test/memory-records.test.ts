import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { audienceForTurn, resolveAudience, resolveOwner, TurnAudienceRegistry } from "../src/memory/asker";
import {
	type AccessGrantedEvent,
	type AccessRequest,
	type Audience,
	canView,
	type MemoryRecord,
	RecordStore,
	RecordStoreError,
	sanitizeSummary,
	sourceFromOrigin,
} from "../src/memory/records";

const OWNER = "slack:UOWNER";
const OTHER = "slack:UOTHER";
const THIRD = "slack:UTHIRD";

let base = "";
let clock = new Date("2026-12-10T00:00:00.000Z");
let events: AccessGrantedEvent[] = [];
let prompted: AccessRequest[] = [];

const dm = (who: string): Audience => ({ kind: "members", members: [who], requester: who });
const publicThread = (who: string): Audience => ({ kind: "org", requester: who });

async function openStore(): Promise<RecordStore> {
	return RecordStore.open({
		dir: join(base, "home", "records"),
		keyFile: join(base, "keys", "memory.key"),
		agentRoots: [join(base, "home", "workspace"), join(base, "home", "memory")],
		now: () => clock,
		notify: (event) => events.push(event),
		approval: {
			promptOwner: async (request) => {
				prompted.push(request);
			},
		},
	});
}

beforeEach(async () => {
	base = await mkdtemp(join(tmpdir(), "gajaeway-records-"));
	await mkdir(join(base, "home", "workspace"), { recursive: true });
	await mkdir(join(base, "home", "memory"), { recursive: true });
	await mkdir(join(base, "keys"), { recursive: true, mode: 0o700 });
	await writeFile(join(base, "keys", "memory.key"), randomBytes(32), { mode: 0o600 });
	clock = new Date("2026-12-10T00:00:00.000Z");
	events = [];
	prompted = [];
});

afterEach(async () => {
	if (base) await rm(base, { recursive: true, force: true });
	base = "";
});

describe("canView", () => {
	const record = (kind: MemoryRecord["source"]["kind"]): MemoryRecord => ({
		id: "r1",
		owner: OWNER,
		created_at: clock.toISOString(),
		source: { kind, id: "C1" },
		participants_snapshot: [OWNER, OTHER],
		body: "body",
		refs: [],
	});

	test("a DM or private-channel participant is not granted by participation alone", () => {
		expect(canView(dm(OTHER), record("dm"), [], clock)).toBe(false);
		expect(canView(dm(OTHER), record("private_channel"), [], clock)).toBe(false);
		expect(canView(dm(OWNER), record("dm"), [], clock)).toBe(true);
	});

	test("no verified human sees only public records", () => {
		expect(canView({ kind: "none" }, record("public_channel"), [], clock)).toBe(true);
		expect(canView({ kind: "none" }, record("local"), [], clock)).toBe(false);
	});

	test("a members audience needs every reader covered", () => {
		const both: Audience = { kind: "members", members: [OWNER, OTHER], requester: OWNER };
		expect(canView(both, record("local"), [], clock)).toBe(false);
	});

	test("unknown channel visibility derives a private source", () => {
		expect(sourceFromOrigin({ platform: "slack", kind: "channel", conversationId: "C1" }).kind).toBe("private_channel");
		expect(sourceFromOrigin({ platform: "slack", kind: "dm", conversationId: "D1", peerId: "U1" }).kind).toBe("dm");
	});
});

describe("record store", () => {
	test("1) a DM record queried by someone else returns nothing and withholds it", async () => {
		const store = await openStore();
		await store.write({
			owner: OWNER,
			source: { kind: "dm", id: "D1" },
			participants_snapshot: [OWNER, OTHER],
			body: "연봉 협상 결정 사항",
			refs: [],
		});
		const result = await store.recall(dm(OTHER), "연봉 협상");
		expect(result.records).toHaveLength(0);
		expect(result.withheld).toBeGreaterThanOrEqual(1);
		expect(result.status).toBe("not_shared");
		expect(JSON.stringify(result)).not.toContain("연봉");
		expect(JSON.stringify(result)).not.toContain(OWNER);
	});

	test("2) a public-channel record is visible to any asker", async () => {
		const store = await openStore();
		await store.write({
			owner: OWNER,
			source: { kind: "public_channel", id: "C1" },
			participants_snapshot: [],
			body: "release freeze decided for friday",
			refs: [],
		});
		const result = await store.recall(dm(THIRD), "release freeze");
		expect(result.status).toBe("ok");
		expect(result.records.map((item) => item.record.body)).toEqual(["release freeze decided for friday"]);
		expect(result.records[0]?.access).toBe("public");
	});

	test("3) the owner sees their own DM record", async () => {
		const store = await openStore();
		await store.write({
			owner: OWNER,
			source: { kind: "dm", id: "D1" },
			participants_snapshot: [OWNER],
			body: "dentist moved to thursday",
			refs: [],
		});
		const result = await store.recall(dm(OWNER), "dentist");
		expect(result.records).toHaveLength(1);
		expect(result.records[0]?.access).toBe("owner");
	});

	test("4) ingest rejects a summary carrying a secret-shaped value and stores nothing", async () => {
		const store = await openStore();
		await expect(
			store.ingest({
				owner: OWNER,
				sessionId: "s1",
				summary: "Decided to rotate keys. api_key=sk-live-0123456789abcdefghijklmnop",
			}),
		).rejects.toMatchObject({ code: "secret_detected" });
		expect((await store.recall(dm(OWNER), "")).status).toBe("empty");
	});

	test("5) an agent shell reading the raw store and agent roots finds zero plaintext", async () => {
		const store = await openStore();
		const marker = "PLAINTEXT-MARKER-q7Zr";
		await store.ingest({ owner: OWNER, sessionId: "s-shell", summary: `Decided ${marker} because reasons.` });
		await store.write({
			owner: OWNER,
			source: { kind: "dm", id: "D9" },
			participants_snapshot: [OWNER, OTHER],
			body: `dm ${marker}`,
			refs: [],
		});
		const shell = Bun.spawnSync([
			"sh",
			"-c",
			'cat "$1"/records/r/* "$1"/records/state.bin; grep -r . "$1"/workspace "$1"/memory || true',
			"sh",
			join(base, "home"),
		]);
		const output = Buffer.concat([shell.stdout, shell.stderr]).toString("latin1");
		// The shell really read the ciphertext (two records plus sealed state).
		expect(output.length).toBeGreaterThan(100);
		expect(output).not.toContain(marker);
		expect(output).not.toContain(OWNER);
		// The store refuses to put its key or ciphertext where the agent workspace lives.
		await expect(
			RecordStore.open({
				dir: join(base, "home", "records2"),
				keyFile: join(base, "home", "workspace", "memory.key"),
				agentRoots: [join(base, "home", "workspace"), join(base, "home", "memory")],
			}),
		).rejects.toMatchObject({ code: "inside_agent_root" });
		await expect(
			RecordStore.open({
				dir: join(base, "home", "memory", "records"),
				keyFile: join(base, "keys", "other.key"),
				agentRoots: [join(base, "home", "workspace"), join(base, "home", "memory")],
			}),
		).rejects.toMatchObject({ code: "inside_agent_root" });
		// A missing key is never minted on the fly.
		await expect(
			RecordStore.open({
				dir: join(base, "home", "records3"),
				keyFile: join(base, "keys", "absent.key"),
				agentRoots: [join(base, "home", "workspace")],
			}),
		).rejects.toMatchObject({ code: "bad_master_key" });
	});

	test("6) a grant opens only its record; the owner's other private records stay withheld", async () => {
		const store = await openStore();
		const shared = await store.ingest({ owner: OWNER, sessionId: "s1", summary: "Chose sqlite for the queue." });
		await store.ingest({ owner: OWNER, sessionId: "s2", summary: "Chose bun for the queue tooling." });
		await store.grant({
			by: OWNER,
			scope: { kind: "record", record_id: shared.record.id },
			asker: OTHER,
			expiresAt: "2026-12-20T00:00:00.000Z",
		});
		const result = await store.recall(dm(OTHER), "queue");
		expect(result.records.map((item) => item.record.id)).toEqual([shared.record.id]);
		expect(result.records[0]?.access).toBe("granted");
		expect(result.withheld).toBe(1);
	});

	test("7) an expired grant withholds the record again", async () => {
		const store = await openStore();
		const { record } = await store.ingest({ owner: OWNER, sessionId: "s1", summary: "Picked the blue logo." });
		await store.grant({
			by: OWNER,
			scope: { kind: "record", record_id: record.id },
			asker: OTHER,
			expiresAt: "2026-12-11T00:00:00.000Z",
		});
		expect((await store.recall(dm(OTHER), "logo")).records).toHaveLength(1);
		clock = new Date("2026-12-11T00:00:00.000Z");
		const result = await store.recall(dm(OTHER), "logo");
		expect(result.records).toHaveLength(0);
		expect(result.status).toBe("not_shared");
	});

	test("8) a revoked grant withholds the record; only the granter may revoke", async () => {
		const store = await openStore();
		const { record } = await store.ingest({ owner: OWNER, sessionId: "s1", summary: "Picked the blue logo." });
		const grant = await store.grant({
			by: OWNER,
			scope: { kind: "record", record_id: record.id },
			asker: OTHER,
			expiresAt: "2026-12-30T00:00:00.000Z",
		});
		await expect(store.revoke(OTHER, grant.id)).rejects.toMatchObject({ code: "not_owner" });
		expect((await store.recall(dm(OTHER), "logo")).records).toHaveLength(1);
		await store.revoke(OWNER, grant.id);
		expect((await store.recall(dm(OTHER), "logo")).status).toBe("not_shared");
	});

	test("9) a project grant does not open another project's records", async () => {
		const store = await openStore();
		await store.ingest({
			owner: OWNER,
			sessionId: "s1",
			project: "alpha",
			summary: "Deploy cadence is weekly.",
			share: "project",
			shareWith: OTHER,
		});
		await store.ingest({ owner: OWNER, sessionId: "s2", project: "beta", summary: "Deploy cadence is daily." });
		const result = await store.recall(dm(OTHER), "deploy cadence");
		expect(result.records.map((item) => item.record.project)).toEqual(["alpha"]);
		expect(result.withheld).toBe(1);
	});

	test("default ingest shares nothing and there is no implicit grant", async () => {
		const store = await openStore();
		const result = await store.ingest({ owner: OWNER, sessionId: "s1", summary: "Kept the old parser." });
		expect(result.grant).toBeUndefined();
		expect(await store.grants(OWNER)).toEqual([]);
	});

	test("10) a withheld query opens one pending access request for the owner", async () => {
		const store = await openStore();
		await store.ingest({ owner: OWNER, sessionId: "s1", project: "alpha", summary: "Chose postgres." });
		await store.ingest({ owner: OWNER, sessionId: "s2", project: "alpha", summary: "Chose postgres replicas." });
		const result = await store.recall(dm(OTHER), "postgres");
		expect(result.status).toBe("not_shared");
		const requests = await store.requests(OWNER);
		expect(requests).toHaveLength(1);
		expect(requests[0]).toMatchObject({
			status: "pending",
			asker: OTHER,
			scope: { kind: "project", owner: OWNER, project: "alpha" },
		});
		expect(prompted.map((request) => request.id)).toEqual([requests[0]?.id as string]);
		await store.recall(dm(OTHER), "postgres");
		expect(await store.requests(OWNER)).toHaveLength(1);
		// Denial keeps the asker at `not_shared` with no reason attached.
		await store.deny(OWNER, requests[0]?.id as string);
		const denied = await store.recall(dm(OTHER), "postgres");
		expect(denied).toEqual({ status: "not_shared", records: [], withheld: 2 });
	});

	test("pending requests expire", async () => {
		const store = await openStore();
		await store.ingest({ owner: OWNER, sessionId: "s1", summary: "Chose postgres." });
		await store.recall(dm(OTHER), "postgres");
		clock = new Date("2026-12-14T00:00:00.000Z");
		expect((await store.requests(OWNER))[0]?.status).toBe("expired");
	});

	test("11) approval grants the project, notifies the asker, and opens the records", async () => {
		const store = await openStore();
		await store.ingest({
			owner: OWNER,
			ownerName: "민혁",
			tool: "codex",
			sessionId: "s1",
			project: "alpha",
			summary: "Chose postgres because of jsonb.",
		});
		await store.recall(dm(OTHER), "postgres");
		const [request] = await store.requests(OWNER);
		await expect(store.approve(OTHER, request?.id as string)).rejects.toMatchObject({ code: "not_owner" });
		const grant = await store.approve(OWNER, request?.id as string);
		expect(grant.scope).toEqual({ kind: "project", owner: OWNER, project: "alpha" });
		expect(events).toEqual([
			{ type: "access_granted", request_id: request?.id as string, asker: OTHER, label: "민혁님 Codex 세션(승인됨)" },
		]);
		const result = await store.recall(dm(OTHER), "postgres");
		expect(result.status).toBe("ok");
		expect(result.records[0]?.label).toBe("민혁님 Codex 세션(승인됨)");
	});

	test("12) ingest removes code blocks and keeps the decision prose", async () => {
		const summary = [
			"Decided to drop the cache layer because hit rate was 3%.",
			"",
			"```ts",
			"const cache = new Map();",
			"```",
			"",
			"    rm -rf build/",
			"",
			"Reason: simpler invalidation.",
		].join("\n");
		expect(sanitizeSummary(summary)).toBe(
			"Decided to drop the cache layer because hit rate was 3%.\n\nReason: simpler invalidation.",
		);
		const store = await openStore();
		const { record } = await store.ingest({ owner: OWNER, sessionId: "s1", summary });
		expect(record.body).not.toContain("new Map");
		expect(record.body).not.toContain("rm -rf");
		await expect(
			store.ingest({ owner: OWNER, sessionId: "s2", summary: "```\nonly code\n```" }),
		).rejects.toBeInstanceOf(RecordStoreError);
	});

	test("14) a grantee asking in a public thread gets no body and a deliver_via_dm hint", async () => {
		const store = await openStore();
		const { record } = await store.ingest({ owner: OWNER, sessionId: "s1", summary: "Hiring plan: two backend." });
		await store.grant({
			by: OWNER,
			scope: { kind: "record", record_id: record.id },
			asker: OTHER,
			expiresAt: "2026-12-30T00:00:00.000Z",
		});
		const result = await store.recall(publicThread(OTHER), "hiring plan");
		expect(result.records).toHaveLength(0);
		expect(result.withheld).toBe(1);
		expect(result.hint).toBe("deliver_via_dm");
		expect(JSON.stringify(result)).not.toContain("backend");
		// The grantee already has access, so no new request is raised for it.
		expect(await store.requests(OWNER)).toEqual([]);
		// A private channel with a non-grantee member is withheld the same way.
		const mixed = await store.recall({ kind: "members", members: [OTHER, THIRD], requester: OTHER }, "hiring plan");
		expect(mixed.records).toHaveLength(0);
		expect(mixed.hint).toBe("deliver_via_dm");
	});

	test("15) the same question in the grantee's DM shows the record", async () => {
		const store = await openStore();
		const { record } = await store.ingest({ owner: OWNER, sessionId: "s1", summary: "Hiring plan: two backend." });
		await store.grant({
			by: OWNER,
			scope: { kind: "record", record_id: record.id },
			asker: OTHER,
			expiresAt: "2026-12-30T00:00:00.000Z",
		});
		const result = await store.recall(dm(OTHER), "hiring plan");
		expect(result.records.map((item) => item.record.body)).toEqual(["Hiring plan: two backend."]);
		expect(result.hint).toBeUndefined();
	});

	test("retraction shreds the record and its grants", async () => {
		const store = await openStore();
		const { record } = await store.ingest({
			owner: OWNER,
			sessionId: "s1",
			summary: "Wrong paste.",
			share: "session",
			shareWith: OTHER,
		});
		await expect(store.retract(OTHER, record.id)).rejects.toMatchObject({ code: "not_owner" });
		await store.retract(OWNER, record.id);
		expect((await store.recall(dm(OWNER), "")).status).toBe("empty");
		expect(await store.grants(OWNER)).toEqual([]);
		const listing = Bun.spawnSync(["ls", join(base, "home", "records", "r")]).stdout.toString();
		expect(listing).not.toContain(record.id);
	});

	test("owner-local queries are labelled as owner-local-only", async () => {
		const store = await openStore();
		await store.ingest({
			owner: OWNER,
			ownerName: "민혁",
			tool: "claude-code",
			sessionId: "s1",
			summary: "Chose vitest.",
		});
		const result = await store.recall(
			{ kind: "members", members: [OWNER], requester: OWNER, ownerLocal: true },
			"vitest",
		);
		expect(result.records[0]?.label).toBe("민혁님 Claude Code 세션(본인) · owner 로컬 세션 전용");
	});
});

describe("runtime-bound audience", () => {
	test("13) a forged asker in the request is ignored; the turn token's audience wins", async () => {
		const registry = new TurnAudienceRegistry();
		const audience = audienceForTurn({
			origin: { platform: "slack", kind: "dm", conversationId: "D1", peerId: "UOTHER" },
			authorId: "UOTHER",
		});
		const token = registry.mint(audience);
		const forged = { turnToken: token, asker: OWNER, audience: dm(OWNER) };
		const resolved = resolveAudience(forged, registry);
		expect(resolved).toEqual(dm(OTHER));
		const store = await openStore();
		await store.write({
			owner: OWNER,
			source: { kind: "dm", id: "D0" },
			participants_snapshot: [OWNER],
			body: "owner private plan",
			refs: [],
		});
		const result = await store.recall(resolved, "private plan");
		expect(result.records).toHaveLength(0);
		expect(result.withheld).toBe(1);
		// Without a live token nothing verified remains: fail closed.
		const claimOnly = { asker: OWNER, audience: dm(OWNER) };
		expect(resolveAudience(claimOnly, registry)).toEqual({ kind: "none" });
		registry.revoke(token);
		expect(resolveAudience({ turnToken: token }, registry)).toEqual({ kind: "none" });
	});

	test("turn tokens expire", () => {
		const registry = new TurnAudienceRegistry();
		const token = registry.mint(dm(OTHER), 1000, 0);
		expect(registry.resolve(token, 999)).toEqual(dm(OTHER));
		expect(registry.resolve(token, 1000)).toBeUndefined();
	});

	test("bot, lane and monitor turns have no audience; group turns without membership are org", () => {
		const channel = { platform: "slack", kind: "thread", conversationId: "C1:1.2", parentId: "C1" } as const;
		expect(audienceForTurn({ origin: channel, authorId: "UB", authorIsBot: true })).toEqual({ kind: "none" });
		expect(audienceForTurn({ origin: channel, authorId: "UA", laneReport: true })).toEqual({ kind: "none" });
		expect(
			audienceForTurn({ origin: { platform: "monitor", kind: "eventtype", conversationId: "x" }, authorId: "UA" }),
		).toEqual({ kind: "none" });
		expect(audienceForTurn({ origin: channel, authorId: "UA" })).toEqual({ kind: "org", requester: "slack:UA" });
		expect(audienceForTurn({ origin: channel, authorId: "UA", members: ["UA", "UB"] })).toEqual({
			kind: "members",
			members: ["slack:UA", "slack:UB"],
			requester: "slack:UA",
		});
	});

	test("owner operations require the owner credential", () => {
		const auth = { token: "owner-secret-0123456789", principal: OWNER };
		expect(resolveOwner({ ownerToken: "owner-secret-0123456789" }, auth)).toBe(OWNER);
		expect(resolveOwner({ ownerToken: "nope" }, auth)).toBeUndefined();
		expect(resolveOwner({}, auth)).toBeUndefined();
		expect(resolveAudience({ ownerToken: "owner-secret-0123456789" }, new TurnAudienceRegistry(), auth)).toEqual({
			kind: "members",
			members: [OWNER],
			requester: OWNER,
			ownerLocal: true,
		});
	});
});

describe("gateway record surface", () => {
	const saved = { key: process.env.GAJAEWAY_MEMORY_KEY_FILE, dir: process.env.GAJAEWAY_MEMORY_RECORD_DIR };
	afterEach(() => {
		for (const [name, value] of [
			["GAJAEWAY_MEMORY_KEY_FILE", saved.key],
			["GAJAEWAY_MEMORY_RECORD_DIR", saved.dir],
		] as const)
			if (value === undefined) delete process.env[name];
			else process.env[name] = value;
	});

	test("13) over the gateway verb, a forged asker/audience is ignored and owner verbs need the credential", async () => {
		const home = join(base, "home");
		process.env.GAJAEWAY_MEMORY_KEY_FILE = join(base, "keys", "memory.key");
		process.env.GAJAEWAY_MEMORY_RECORD_DIR = join(base, "gateway-records");
		const { configuredRecordStore } = await import("../src/memory/records");
		const { handleMemoryRecordRequest, memoryTurnTokenLine } = await import("../src/server/memory-records");
		const store = (await configuredRecordStore(home)) as RecordStore;
		await store.write({
			owner: OWNER,
			source: { kind: "dm", id: "D0" },
			participants_snapshot: [OWNER],
			body: "owner private roadmap",
			refs: [],
		});
		const line = await memoryTurnTokenLine(home, {
			origin: { platform: "slack", kind: "dm", conversationId: "D2", peerId: "UOTHER" },
			authorId: "UOTHER",
		});
		const token = /--turn-token (\S+)/.exec(line)?.[1];
		expect(token).toBeDefined();
		const forged = await handleMemoryRecordRequest(
			"memory.query",
			{ turnToken: token, query: "roadmap", asker: OWNER, audience: { kind: "members", members: [OWNER] } },
			home,
		);
		expect(forged).toMatchObject({ status: "not_shared", records: [], withheld: 1 });
		const anonymous = await handleMemoryRecordRequest("memory.query", { query: "roadmap", asker: OWNER }, home);
		expect(anonymous).toMatchObject({ status: "not_shared", records: [] });
		await expect(
			handleMemoryRecordRequest("memory.ingest", { summary: "x", sessionId: "s", owner: OWNER }, home),
		).rejects.toMatchObject({ code: "unauthorized" });
		// A bot-authored turn gets no capability at all.
		expect(
			await memoryTurnTokenLine(home, {
				origin: { platform: "slack", kind: "dm", conversationId: "D2", peerId: "UBOT" },
				authorId: "UBOT",
				authorIsBot: true,
			}),
		).toBe("");
	});
});
