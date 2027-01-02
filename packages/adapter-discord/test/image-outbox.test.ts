import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { Buffer } from "node:buffer";
import { mkdir, mkdtemp, open, readFile, realpath, rename, rm, stat, unlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	ensureDurableDirectory,
	ImageOutbox,
	ImageOutboxCapacityError,
	MAX_UNRESOLVED_IMAGE_BYTES,
	type PendingImage,
	syncDirectory,
} from "../src/image-outbox";

/** A message snowflake inside the 30-day replay horizon. */
function recentSnowflake(index: number, at = Date.now() - 60_000): string {
	return String(((BigInt(at) - 1_420_070_400_000n) << 22n) + BigInt(index));
}

describe("ImageOutbox", () => {
	let directory: string;
	let path: string;

	beforeEach(async () => {
		directory = await mkdtemp(join(tmpdir(), "discord-image-outbox-"));
		path = join(directory, "outbox.json");
	});

	afterEach(async () => {
		await rm(directory, { recursive: true, force: true });
	});

	test("round trips an opaque image request across restart with restrictive permissions", async () => {
		const bytes = Buffer.from([0, 1, 2, 127, 128, 254, 255]);
		const entry: PendingImage = {
			messageId: "123456789012345678",
			channelId: "channel-1",
			request: {
				image: { filename: "image.png", data: bytes.toString("base64") },
				prompt: "preserve this request exactly",
			},
		};

		await new ImageOutbox(path).put(entry);
		expect((await stat(path)).mode & 0o077).toBe(0);

		const loaded = await new ImageOutbox(path).load();
		expect(loaded).toEqual([entry]);
		const request = loaded[0]?.request as typeof entry.request;
		expect(request).toEqual(entry.request);
		expect(Buffer.from((request as { image: { data: string } }).image.data, "base64")).toEqual(bytes);
		expect(await readFile(path, "utf8")).toContain(bytes.toString("base64"));
	});

	test("serializes concurrent writes without losing entries", async () => {
		const outbox = new ImageOutbox(path);
		const entries: PendingImage[] = Array.from({ length: 32 }, (_, index) => ({
			messageId: String(123456789012345678n + BigInt(index)),
			channelId: `channel-${index}`,
			request: { index },
		}));

		await Promise.all(entries.map((entry) => outbox.put(entry)));
		const loaded = await new ImageOutbox(path).load();
		expect(loaded).toHaveLength(entries.length);
		expect(new Map(loaded.map((entry) => [entry.messageId, entry]))).toEqual(
			new Map(entries.map((entry) => [entry.messageId, entry])),
		);
	});

	test("overlapping instances do not collide on the shared temp file", async () => {
		const entries: PendingImage[] = Array.from({ length: 8 }, (_, index) => ({
			messageId: String(123456789012345678n + BigInt(index)),
			channelId: `channel-${index}`,
			request: { index },
		}));
		await Promise.all(entries.map((entry) => new ImageOutbox(path).put(entry)));
		const loaded = await new ImageOutbox(path).load();
		const expected = new Set(entries.map((entry) => entry.messageId));
		expect(loaded.length).toBeGreaterThanOrEqual(1);
		expect(loaded.every((entry) => expected.has(entry.messageId))).toBe(true);
	});

	test("removing an entry retains other entries across restart", async () => {
		const outbox = new ImageOutbox(path);
		const removed: PendingImage = { messageId: "123456789012345679", channelId: "channel" };
		const retained: PendingImage = { messageId: "123456789012345680", channelId: "channel" };
		await outbox.put(removed);
		await outbox.put(retained);
		await outbox.remove(removed.messageId);

		expect(await new ImageOutbox(path).load()).toEqual([retained]);
	});

	test("terminal state survives restart", async () => {
		const entry: PendingImage = {
			messageId: "123456789012345681",
			channelId: "channel",
			request: { image: "AAEC/w==" },
			terminal: true,
		};
		await new ImageOutbox(path).put(entry);

		expect(await new ImageOutbox(path).load()).toEqual([entry]);
	});

	test("a stale write cannot replace terminal or completed evidence", async () => {
		const outbox = new ImageOutbox(path);
		const terminal: PendingImage = {
			messageId: "123456789012345682",
			channelId: "channel",
			terminal: true,
			audited: true,
		};
		await outbox.put(terminal);
		await outbox.put({ messageId: terminal.messageId, channelId: "channel", request: { image: "stale" } });
		expect(await outbox.get(terminal.messageId)).toMatchObject({ terminal: true, audited: true });
		expect((await outbox.get(terminal.messageId))?.request).toBeUndefined();

		const completed: PendingImage = {
			messageId: "123456789012345683",
			channelId: "channel",
			completed: true,
			completedAt: 1,
		};
		await outbox.put(completed);
		await outbox.put({ messageId: completed.messageId, channelId: "channel", failureAt: 2 });
		// An async edit/delete terminalization resuming after ACK completion must not
		// downgrade the authoritative completed row to terminal evidence.
		await outbox.put({ messageId: completed.messageId, channelId: "channel", terminal: true, audited: true });
		expect(await outbox.get(completed.messageId)).toMatchObject({ completed: true, completedAt: 1 });

		// Forward evidence still lands: a terminal row can become a completion tombstone.
		await outbox.put({ ...terminal, terminal: false, completed: true, completedAt: 3 });
		expect(await outbox.get(terminal.messageId)).toMatchObject({ completed: true, terminal: false });
	});

	test("parked budget-deferred rows hold their own quota and never consume the work pool", async () => {
		const outbox = new ImageOutbox(path);
		const parked: string[] = [];
		let full = false;
		// Fill the parked pool until it refuses. The bounds are deliberately not
		// restated here so the assertion tracks the constants.
		for (let channel = 0; channel < 8 && !full; channel++) {
			for (let index = 0; index < 80 && !full; index++) {
				const messageId = `1234567890${String(channel).padStart(2, "0")}${String(index).padStart(6, "0")}`;
				try {
					await outbox.put({ messageId, channelId: `channel-${channel}`, deferred: true });
					parked.push(messageId);
				} catch (error) {
					if (!(error instanceof ImageOutboxCapacityError)) throw error;
					// A refusal on this channel's first row means the global parked bound is
					// reached; an earlier one only means this channel is full.
					if (index === 0) full = true;
					break;
				}
			}
		}
		expect(full).toBe(true);
		expect(parked.length).toBeLessThanOrEqual(250);
		// Authorized work is untouched by the parked backlog: its pool is separate.
		await outbox.put({ messageId: "123456789012999000", channelId: "channel-work", request: { image: "work" } });
		expect(await outbox.get("123456789012999000")).toMatchObject({ channelId: "channel-work" });
		// Converting an existing row into the parked pool respects the same bound.
		await expect(
			outbox.put({ messageId: "123456789012999000", channelId: "channel-work", deferred: true }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		// Re-marking an already parked row is a retry, not a new occupant.
		await outbox.put({ messageId: parked[0] as string, channelId: "channel-0", deferred: true });
	});

	test("parked backpressure never consumes the unresolved pool authorized images compete for", async () => {
		const base = 1571558400000000000n;
		const work = Array.from({ length: 750 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: `work-${index % 3}`,
			request: { image: "prepared" },
		}));
		const parked = Array.from({ length: 250 }, (_, index) => ({
			messageId: String(base + 10_000n + BigInt(index)),
			channelId: `parked-${index % 5}`,
			deferred: true,
		}));
		await writeFile(path, JSON.stringify([...work, ...parked]));
		const outbox = new ImageOutbox(path);
		const admitted: PendingImage = {
			messageId: String(base + 20_000n),
			channelId: "work-admitted",
			request: { image: "prepared" },
		};
		// 750 deliverable rows plus 250 parked ones fill the journal only when parked
		// backpressure is charged to the pool it never ran in.
		await expect(outbox.put(admitted)).resolves.toBeUndefined();
		expect(await outbox.get(admitted.messageId)).toEqual(admitted);
		// The parked pool stays bounded on its own, independent of the work pool.
		await expect(
			outbox.put({ messageId: String(base + 20_001n), channelId: "parked-new", deferred: true }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
	});

	test("full parked and unprepared pools preserve prepared admission and enforce channel shares", async () => {
		const base = 1571558400000000000n;
		const work: PendingImage[] = Array.from({ length: 999 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: "work",
			request: { image: "prepared" },
		}));
		const parked: PendingImage[] = Array.from({ length: 250 }, (_, index) => ({
			messageId: String(base + 10_000n + BigInt(index)),
			channelId: `channel-${index % 5}`,
			deferred: true,
		}));
		const preparing: PendingImage[] = Array.from({ length: 249 }, (_, index) => ({
			messageId: String(base + 20_000n + BigInt(index)),
			channelId: `channel-${index % 5}`,
		}));
		await writeFile(path, JSON.stringify([...work, ...parked, ...preparing]));
		const outbox = new ImageOutbox(path);
		const before = await readFile(path, "utf8");
		// Channel 0 already holds 50 unprepared rows: it cannot take channel 4's last slot.
		const overflow: PendingImage = { messageId: String(base + 30_000n), channelId: "channel-0" };
		await expect(outbox.put(overflow)).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect(await readFile(path, "utf8")).toBe(before);
		const last: PendingImage = { messageId: String(base + 30_001n), channelId: "channel-4" };
		await expect(outbox.put(last)).resolves.toBeUndefined();
		const full = await readFile(path, "utf8");
		// A fresh channel cannot exceed the global 250-row preparation bound either.
		await expect(outbox.put({ ...overflow, channelId: "new-channel" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		await expect(outbox.put({ ...overflow, channelId: "new-channel", deferred: true })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		expect(await readFile(path, "utf8")).toBe(full);
		expect(await outbox.get(overflow.messageId)).toBeUndefined();
		// Retries do not require a new preparation slot, and prepared work bypasses both pools.
		await expect(outbox.put({ ...last, failureAt: 1 })).resolves.toBeUndefined();
		const admitted: PendingImage = { ...overflow, request: { image: "prepared" } };
		await expect(outbox.put(admitted)).resolves.toBeUndefined();
		const loaded = await new ImageOutbox(path).load();
		expect(loaded).toContainEqual(admitted);
		expect(loaded.filter((entry) => entry.request)).toHaveLength(1_000);
		expect(loaded.filter((entry) => entry.deferred)).toEqual(parked);
		const unprepared = loaded.filter((entry) => !entry.request && !entry.deferred);
		expect(unprepared).toHaveLength(250);
		for (let channel = 0; channel < 5; channel++) {
			expect(unprepared.filter((entry) => entry.channelId === `channel-${channel}`)).toHaveLength(50);
		}
		// Promotion still respects the prepared quota and must preserve the original intent on overflow.
		await expect(outbox.put({ ...last, request: { image: "prepared" } })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		expect(await outbox.get(last.messageId)).toEqual({ ...last, failureAt: 1 });
	});

	test("a full work pool still records parked backpressure on its own quota", async () => {
		const base = 1571558400000000000n;
		// Spread across two channels so the per-channel evidence reservation leaves the
		// deferred rows' own channel free while the global work pool is still full.
		const work = Array.from({ length: 1_000 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: `work-${index % 2}`,
			request: { image: "prepared" },
		}));
		await writeFile(path, JSON.stringify(work));
		const outbox = new ImageOutbox(path);
		await expect(
			outbox.put({ messageId: String(base + 20_000n), channelId: "channel", request: { image: "prepared" } }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		// Parking is not admission: a full work pool must not turn every budget deferral
		// into a dead letter.
		await expect(
			outbox.put({ messageId: String(base + 20_001n), channelId: "channel", deferred: true }),
		).resolves.toBeUndefined();
	});

	test("terminal evidence at the cap never blocks an admitted intent from progressing", async () => {
		const base = 1571558400000000000n;
		const terminal = Array.from({ length: 500 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: "channel",
			terminal: true,
			audited: true,
		}));
		const pending: PendingImage = { messageId: String(base + 20_000n), channelId: "channel" };
		await writeFile(path, JSON.stringify([...terminal, pending]));
		const outbox = new ImageOutbox(path);
		await expect(outbox.put({ messageId: String(base + 30_000n), channelId: "channel" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		// The evidence cap binds admission only; an already admitted intent must still be
		// able to persist its failure clock and its prepared request.
		await expect(outbox.put({ ...pending, failureAt: Date.now() })).resolves.toBeUndefined();
		await expect(outbox.put({ ...pending, request: { text: "prepared" } })).resolves.toBeUndefined();
		expect(await outbox.get(pending.messageId)).toMatchObject({ request: { text: "prepared" } });
	});

	test("evidence caps reserve capacity for admitted intents that later settle", async () => {
		const base = 1571558400000000000n;
		// 499 terminal rows leave exactly one reserved terminal slot in the channel.
		const terminal = Array.from({ length: 499 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: "channel",
			terminal: true,
			audited: true,
		}));
		await writeFile(path, JSON.stringify(terminal));
		const terminalOutbox = new ImageOutbox(path);
		const firstTerminal: PendingImage = { messageId: String(base + 20_000n), channelId: "channel" };
		await expect(terminalOutbox.put(firstTerminal)).resolves.toBeUndefined();
		await expect(
			terminalOutbox.put({ messageId: String(base + 20_001n), channelId: "channel" }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		await terminalOutbox.put({ ...firstTerminal, terminal: true, audited: true });
		expect((await terminalOutbox.load()).filter((entry) => entry.terminal)).toHaveLength(500);
		// The settled cap still refuses later admissions rather than exceeding 500.
		await expect(
			terminalOutbox.put({ messageId: String(base + 20_002n), channelId: "channel" }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);

		// 1,999 completions leave exactly one reserved completion slot in the channel.
		const completed = Array.from({ length: 1_999 }, (_, index) => ({
			messageId: String(base + 100_000n + BigInt(index)),
			channelId: "channel",
			completed: true,
			completedAt: Date.now(),
		}));
		await writeFile(path, JSON.stringify(completed));
		const completedOutbox = new ImageOutbox(path);
		const firstCompleted: PendingImage = { messageId: String(base + 20_000n), channelId: "channel" };
		await expect(completedOutbox.put(firstCompleted)).resolves.toBeUndefined();
		await expect(
			completedOutbox.put({ messageId: String(base + 20_001n), channelId: "channel" }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		await completedOutbox.put({ ...firstCompleted, completed: true, completedAt: Date.now() });
		expect((await completedOutbox.load()).filter((entry) => entry.completed)).toHaveLength(2_000);
		await expect(
			completedOutbox.put({ messageId: String(base + 20_002n), channelId: "channel" }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
	});

	test("evidence caps bind new terminal and completion inserts against reservations", async () => {
		const base = 1571558400000000000n;
		const terminal = Array.from({ length: 499 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: "channel",
			terminal: true,
			audited: true,
		}));
		await writeFile(path, JSON.stringify(terminal));
		const outbox = new ImageOutbox(path);
		await outbox.put({ messageId: String(base + 20_000n), channelId: "channel" });
		// The admitted unresolved row reserved the 500th terminal slot, so a new
		// terminal insertion cannot consume it and later push terminal evidence past 500.
		await expect(
			outbox.put({ messageId: String(base + 20_001n), channelId: "channel", terminal: true, audited: true }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect((await outbox.load()).filter((entry) => entry.terminal)).toHaveLength(499);

		const completed = Array.from({ length: 1_999 }, (_, index) => ({
			messageId: String(base + 100_000n + BigInt(index)),
			channelId: "channel",
			completed: true,
			completedAt: Date.now(),
		}));
		await writeFile(path, JSON.stringify(completed));
		const completedOutbox = new ImageOutbox(path);
		await completedOutbox.put({ messageId: String(base + 20_000n), channelId: "channel" });
		// A source-less completion tombstone cannot consume the completion slot reserved
		// by the admitted unresolved row either.
		await expect(
			completedOutbox.put({
				messageId: String(base + 20_001n),
				channelId: "channel",
				completed: true,
				completedAt: Date.now(),
				payloadUnknown: true,
			}),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect((await completedOutbox.load()).filter((entry) => entry.completed)).toHaveLength(1_999);

		// Terminal rows count toward the combined completion reservation because they
		// can still advance to completion evidence.
		const mixed = Array.from({ length: 1_600 }, (_, index) => ({
			messageId: String(base + 200_000n + BigInt(index)),
			channelId: "channel",
			completed: true,
			completedAt: Date.now(),
		}));
		await writeFile(path, JSON.stringify([...terminal, ...mixed]));
		const mixedOutbox = new ImageOutbox(path);
		await expect(mixedOutbox.put({ messageId: String(base + 20_000n), channelId: "channel" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
	});

	test("a declined fence converted to accepted completion respects completion reservations", async () => {
		const base = 1571558400000000000n;
		const at = Date.now() - 60_000;
		const completed = Array.from({ length: 1_999 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: "channel",
			completed: true,
			completedAt: Date.now(),
		}));
		const declined = {
			messageId: recentSnowflake(20_000, at),
			channelId: "channel",
			completed: true,
			completedAt: Date.now(),
			declined: true,
			declinedPending: true,
		};
		await writeFile(path, JSON.stringify([...completed, declined]));
		const outbox = new ImageOutbox(path);
		const unresolved: PendingImage = { messageId: recentSnowflake(20_001, at), channelId: "channel" };
		await expect(outbox.put(unresolved)).resolves.toBeUndefined();
		// Converting the declined fence to accepted completion would leave 2,001
		// completions once the admitted unresolved row settles, so it is refused.
		await expect(
			outbox.put({ messageId: declined.messageId, channelId: "channel", completed: true, completedAt: Date.now() }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect(await outbox.get(declined.messageId)).toMatchObject({ declined: true, declinedPending: true });
		// Without the competing reservation the conversion still settles at the cap.
		await outbox.remove(unresolved.messageId);
		await expect(
			outbox.put({ messageId: declined.messageId, channelId: "channel", completed: true, completedAt: Date.now() }),
		).resolves.toBeUndefined();
		expect(await outbox.get(declined.messageId)).toMatchObject({ completed: true });
	});

	test("drops one corrupt record but keeps readable intents", async () => {
		const valid: PendingImage = { messageId: "123456789012345683", channelId: "channel" };
		await writeFile(path, JSON.stringify([valid, { messageId: "not-a-snowflake", channelId: "channel" }]));
		expect(await new ImageOutbox(path).load()).toEqual([valid]);
	});

	test("retains completion tombstones until the watermark compacts them", async () => {
		const now = Date.now();
		const expired = "123456789012345685";
		const recent = "123456789012345686";
		const pending: PendingImage = { messageId: "123456789012345684", channelId: "channel" };
		await writeFile(
			path,
			JSON.stringify([
				{ messageId: expired, channelId: "channel", completed: true, completedAt: now - 8 * 24 * 60 * 60 * 1000 },
				{ messageId: recent, channelId: "channel", completed: true, completedAt: now - 60_000 },
				pending,
			]),
		);
		const loaded = await new ImageOutbox(path).load();
		expect(loaded).toHaveLength(3);
		expect(loaded).toContainEqual({
			messageId: expired,
			channelId: "channel",
			completed: true,
			completedAt: now - 8 * 24 * 60 * 60 * 1000,
		});
		expect(loaded).toContainEqual({
			messageId: recent,
			channelId: "channel",
			completed: true,
			completedAt: now - 60_000,
		});
		expect(loaded).toContainEqual(pending);
	});

	test("fails closed for malformed JSON and invalid state", async () => {
		for (const contents of ["{", "null"]) {
			await writeFile(path, contents);
			const outbox = new ImageOutbox(path);
			await expect(outbox.load()).rejects.toThrow();
			expect(await readFile(path, "utf8")).toBe(contents);
		}
	});

	test("propagates filesystem errors and recovers after repair", async () => {
		const parent = join(directory, "blocked");
		await writeFile(parent, "not a directory");
		const outbox = new ImageOutbox(join(parent, "outbox.json"));
		const entry: PendingImage = { messageId: "123456789012345682", channelId: "channel" };

		await expect(outbox.put(entry)).rejects.toThrow();
		await unlink(parent);
		await mkdir(parent);
		await outbox.put(entry);
		expect(await new ImageOutbox(join(parent, "outbox.json")).load()).toEqual([entry]);
	});

	test("syncs every directory entry on the path once, including directories created elsewhere", async () => {
		const root = await realpath(directory);
		// Another component (for example the adapter lease) created these without an fsync.
		await mkdir(join(root, "home", "adapters"), { recursive: true });
		const target = join(root, "home", "adapters", "discord");
		const synced: string[] = [];
		const recordingOpen = (async (path: string, flags: string, mode?: number) => {
			synced.push(path);
			return open(path, flags as "r", mode);
		}) as typeof open;
		await ensureDurableDirectory(target, recordingOpen);
		expect((await stat(target)).isDirectory()).toBe(true);
		expect(synced.slice(-3)).toEqual([root, join(root, "home"), join(root, "home", "adapters")]);

		synced.length = 0;
		await ensureDurableDirectory(target, recordingOpen);
		expect(synced).toEqual([]);

		// A removed and recreated hierarchy is no longer durable.
		await rm(target, { recursive: true });
		await ensureDurableDirectory(target, recordingOpen);
		expect(synced.at(-1)).toBe(join(root, "home", "adapters"));

		// Another process can recreate an already-existing path with a new identity.
		await rename(target, `${target}-old`);
		await mkdir(target, { recursive: true });
		synced.length = 0;
		await ensureDurableDirectory(target, recordingOpen);
		expect(synced).toEqual([join(root, "home", "adapters")]);
	});

	test("an unreadable ancestor does not block admission and is not cached as durable", async () => {
		const root = await realpath(directory);
		const parent = join(root, "denied");
		const target = join(parent, "leaf");
		const deniedOpen = (async (path: string, flags: string, mode?: number) => {
			if (path === parent) throw Object.assign(new Error("EACCES"), { code: "EACCES" });
			return open(path, flags as "r", mode);
		}) as typeof open;
		await ensureDurableDirectory(target, deniedOpen);
		expect((await stat(target)).isDirectory()).toBe(true);
		const synced: string[] = [];
		await ensureDurableDirectory(target, (async (path: string, flags: string, mode?: number) => {
			synced.push(path);
			return open(path, flags as "r", mode);
		}) as typeof open);
		expect(synced).toEqual([parent]);
	});

	test("a failed ancestor fsync is retried although the directory now exists", async () => {
		const root = await realpath(directory);
		const target = join(root, "retry", "leaf");
		const failingOpen = (async (path: string, flags: string, mode?: number) => {
			if (path === join(root, "retry")) throw Object.assign(new Error("EIO"), { code: "EIO" });
			return open(path, flags as "r", mode);
		}) as typeof open;
		await expect(ensureDurableDirectory(target, failingOpen)).rejects.toThrow("EIO");
		expect((await stat(target)).isDirectory()).toBe(true);
		const synced: string[] = [];
		await ensureDurableDirectory(target, (async (path: string, flags: string, mode?: number) => {
			synced.push(path);
			return open(path, flags as "r", mode);
		}) as typeof open);
		expect(synced).toEqual([join(root, "retry")]);
	});

	test("a put retains completion evidence until the watermark compacts it", async () => {
		const outbox = new ImageOutbox(path);
		const completed = "123456789012345687";
		const entry = {
			messageId: completed,
			channelId: "channel",
			completed: true,
			completedAt: Date.now() - 8 * 24 * 60 * 60 * 1000,
		};
		await outbox.put(entry);
		const pending: PendingImage = { messageId: "123456789012345688", channelId: "channel" };
		await outbox.put(pending);
		expect(await outbox.load()).toEqual([entry, pending]);
	});

	test("keeps terminal evidence until the watermark compacts it", async () => {
		const old = { messageId: "123456789012345681", channelId: "channel", terminal: true, audited: true };
		const recent = { messageId: "1571558346320773120", channelId: "channel", terminal: true, audited: true };
		await writeFile(path, JSON.stringify([old, recent]));
		expect(await new ImageOutbox(path).load()).toEqual([old, recent]);
	});

	test("completed evidence bounds admission when no watermark is available", async () => {
		const base = 1571558400000000000n;
		const pending: PendingImage = { messageId: String(base + 20_000n), channelId: "channel" };
		await writeFile(
			path,
			JSON.stringify([
				...Array.from({ length: 10_000 }, (_, index) => ({
					messageId: String(base + BigInt(index)),
					channelId: "channel",
					completed: true,
					completedAt: Date.now(),
				})),
				pending,
			]),
		);
		const outbox = new ImageOutbox(path);
		await expect(outbox.put({ messageId: String(base + 30_000n), channelId: "channel" })).rejects.toThrow(
			"admission bound",
		);
		expect((await outbox.load()).filter((entry) => entry.completed)).toHaveLength(10_000);
		// The completion cap is an admission gate, never a reason to evict evidence or to
		// freeze an intent that is already past admission.
		await expect(outbox.put({ ...pending, failureAt: Date.now() })).resolves.toBeUndefined();
		await expect(outbox.put({ ...pending, request: { text: "prepared" } })).resolves.toBeUndefined();
		expect(await outbox.get(pending.messageId)).toMatchObject({ request: { text: "prepared" } });
		expect((await outbox.load()).filter((entry) => entry.completed)).toHaveLength(10_000);
	});

	test("payloadUnknown tombstones obey the global completed evidence bound", async () => {
		const base = 1571558400000000000n;
		const completed = Array.from({ length: 10_000 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: `channel-${index % 10}`,
			completed: true,
			completedAt: Date.now(),
		}));
		await writeFile(path, JSON.stringify(completed));
		const outbox = new ImageOutbox(path);
		await expect(
			outbox.put({
				messageId: String(base + 20_000n),
				channelId: "quiet",
				completed: true,
				completedAt: Date.now(),
				payloadUnknown: true,
			}),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect((await outbox.load()).filter((entry) => entry.completed)).toHaveLength(10_000);
	});

	test("payloadUnknown tombstones obey the per-channel completed evidence bound", async () => {
		const base = 1571558400000000000n;
		const completed = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: "noisy",
			completed: true,
			completedAt: Date.now(),
		}));
		await writeFile(path, JSON.stringify(completed));
		const outbox = new ImageOutbox(path);
		await expect(
			outbox.put({
				messageId: String(base + 20_000n),
				channelId: "noisy",
				completed: true,
				completedAt: Date.now(),
				payloadUnknown: true,
			}),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		await expect(
			outbox.put({
				messageId: String(base + 20_001n),
				channelId: "quiet",
				completed: true,
				completedAt: Date.now(),
				payloadUnknown: true,
			}),
		).resolves.toBeUndefined();
		expect((await outbox.load()).filter((entry) => entry.completed)).toHaveLength(2_001);
	});

	test("completed evidence admission is isolated per channel within the global bound", async () => {
		const base = 1571558400000000000n;
		const noisy = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: "noisy",
			completed: true,
			completedAt: Date.now(),
		}));
		await writeFile(path, JSON.stringify(noisy));
		const outbox = new ImageOutbox(path);
		await expect(outbox.put({ messageId: String(base + 20_000n), channelId: "noisy" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		const quiet: PendingImage = { messageId: String(base + 20_001n), channelId: "quiet" };
		await expect(outbox.put(quiet)).resolves.toBeUndefined();
		expect(await outbox.get(quiet.messageId)).toEqual(quiet);
		expect((await outbox.load()).filter((entry) => entry.completed)).toHaveLength(2_000);
	});

	test("declined fences share a bounded admission budget without eviction", async () => {
		const at = Date.now() - 60_000;
		const declined = Array.from({ length: 1_999 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "channel",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		}));
		const pending: PendingImage = {
			messageId: recentSnowflake(19_000, at),
			channelId: "channel",
			request: { image: "prepared" },
		};
		await writeFile(path, JSON.stringify([...declined, pending]));
		const outbox = new ImageOutbox(path);
		// The boundary is declined fences plus unresolved intents that could still
		// become declined: 1,999 + 1 already fills the 2,000-row budget.
		await expect(outbox.put({ messageId: recentSnowflake(20_000, at), channelId: "channel" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		// An already admitted intent still progresses at the boundary, and settling it
		// as declined does not evict any existing restore fence.
		await expect(outbox.put({ ...pending, failureAt: Date.now() })).resolves.toBeUndefined();
		await expect(
			outbox.put({
				messageId: pending.messageId,
				channelId: pending.channelId,
				completed: true,
				completedAt: Date.now(),
				declined: true,
			}),
		).resolves.toBeUndefined();
		const loaded = await outbox.load();
		expect(loaded.filter((entry) => entry.declined === true)).toHaveLength(2_000);
		// The full fence set stays intact and keeps refusing new admission.
		await expect(outbox.put({ messageId: recentSnowflake(20_001, at), channelId: "channel" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		expect((await outbox.load()).filter((entry) => entry.declined === true)).toHaveLength(2_000);
	});

	test("byte-expensive declined fences hit the per-channel byte budget without eviction", async () => {
		const at = Date.now() - 60_000;
		const rows = Array.from({ length: 300 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "dm",
			completed: true,
			completedAt: Date.now(),
			declined: true,
			dm: true,
			sourceIdentity: "attachment",
			sourceText: "x".repeat(2_000),
		}));
		await writeFile(path, JSON.stringify(rows));
		const outbox = new ImageOutbox(path);
		// 300 rows stay below the 2,000-row channel share but exceed the 512 KiB
		// per-channel byte share while remaining below the global byte budget.
		expect((await outbox.load()).filter((entry) => entry.declined === true)).toHaveLength(300);
		await expect(outbox.put({ messageId: recentSnowflake(20_000, at), channelId: "dm" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		const other: PendingImage = { messageId: recentSnowflake(20_001, at), channelId: "other" };
		await expect(outbox.put(other)).resolves.toBeUndefined();
		expect(await outbox.get(other.messageId)).toEqual(other);
		expect((await outbox.load()).filter((entry) => entry.declined === true)).toHaveLength(300);
	});

	test("first-seen declined fences share the global byte budget without eviction", async () => {
		const at = Date.now() - 60_000;
		const origin = { platform: "discord", kind: "channel", conversationId: "guild" } as const;
		// Five channels stay under both their per-channel row and byte shares, while
		// their combined payload exceeds the 1 MiB global declined-fence byte budget.
		const rows = Array.from({ length: 500 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: `channel-${index % 5}`,
			completed: true,
			completedAt: Date.now(),
			declined: true,
			sourceText: "x".repeat(2_000),
		}));
		await writeFile(path, JSON.stringify(rows));
		const outbox = new ImageOutbox(path);
		await expect(
			outbox.put({
				messageId: recentSnowflake(20_000, at),
				channelId: "other",
				completed: true,
				completedAt: Date.now(),
				declined: true,
				origin,
			}),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect(JSON.parse(await readFile(path, "utf8"))).toHaveLength(500);
	});

	test("declined-fence projection reserves reachable guild origin metadata", async () => {
		const at = Date.now() - 60_000;
		const limit = 512 * 1024;
		const origin = {
			platform: "discord" as const,
			kind: "thread" as const,
			conversationId: "thread-origin-projection",
			parentId: "parent-origin-projection",
			threadVisibility: "public" as const,
		};
		const admittedId = recentSnowflake(20_000, at);
		const projected = (withOrigin: boolean) =>
			Buffer.byteLength(
				JSON.stringify({
					messageId: admittedId,
					channelId: "guild",
					completed: true,
					completedAt: Date.now(),
					declined: true,
					...(withOrigin ? { origin } : {}),
				}),
				"utf8",
			);
		const row: PendingImage = {
			messageId: recentSnowflake(1, at),
			channelId: "guild",
			completed: true,
			completedAt: Date.now(),
			declined: true,
			sourceText: "",
		};
		const target = limit - projected(false) - 4;
		const padding = target - Buffer.byteLength(JSON.stringify(row), "utf8");
		await writeFile(path, JSON.stringify([{ ...row, sourceText: "x".repeat(padding) }]));
		const outbox = new ImageOutbox(path);
		// The origin-less projection would fit in the remaining four bytes, but the
		// final declined tombstone must reserve the reachable guild origin too.
		await expect(outbox.put({ messageId: admittedId, channelId: "guild", origin })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
	});

	test("declined completion compacts origin instead of bypassing the byte budget", async () => {
		const at = Date.now() - 60_000;
		const limit = 512 * 1024;
		const origin = {
			platform: "discord" as const,
			kind: "thread" as const,
			conversationId: "thread-origin-completion",
			parentId: "parent-origin-completion",
			threadVisibility: "public" as const,
		};
		const id = recentSnowflake(20_000, at);
		const minimal = Buffer.byteLength(
			JSON.stringify({
				messageId: id,
				channelId: "guild",
				completed: true,
				completedAt: Date.now(),
				declined: true,
			}),
			"utf8",
		);
		const row: PendingImage = {
			messageId: recentSnowflake(1, at),
			channelId: "guild",
			completed: true,
			completedAt: Date.now(),
			declined: true,
			sourceText: "",
		};
		const target = limit - minimal - 4;
		const padding = target - Buffer.byteLength(JSON.stringify(row), "utf8");
		await writeFile(path, JSON.stringify([{ ...row, sourceText: "x".repeat(padding) }]));
		const outbox = new ImageOutbox(path);
		await outbox.put({ messageId: id, channelId: "guild" });
		await outbox.put({
			messageId: id,
			channelId: "guild",
			completed: true,
			completedAt: Date.now(),
			declined: true,
			origin,
		});
		const loaded = await outbox.load();
		const completed = loaded.find((entry) => entry.messageId === id);
		expect(completed).toMatchObject({ completed: true, declined: true });
		expect(completed?.origin).toBeUndefined();
		const bytes = loaded
			.filter((entry) => entry.completed && entry.declined)
			.reduce((total, entry) => total + Buffer.byteLength(JSON.stringify(entry), "utf8"), 0);
		expect(bytes).toBeLessThanOrEqual(limit);
	});

	test("context-only fallback dispositions persist past the declined-fence quota", async () => {
		const at = Date.now() - 60_000;
		const declined = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "noisy",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		}));
		await writeFile(path, JSON.stringify(declined));
		const outbox = new ImageOutbox(path);
		await expect(outbox.put({ messageId: recentSnowflake(20_000, at), channelId: "noisy" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		const fallback: PendingImage = {
			messageId: recentSnowflake(20_001, at),
			channelId: "noisy",
			completed: true,
			completedAt: Date.now(),
			declined: true,
			contextOnly: true,
		};
		await expect(outbox.put(fallback)).resolves.toBeUndefined();
		expect(await outbox.get(fallback.messageId)).toEqual(fallback);
		expect(await outbox.get(declined[0]!.messageId)).toEqual(declined[0]);
		expect((await outbox.load()).filter((entry) => entry.declined === true)).toHaveLength(2_001);
		// Regular first-seen declined fences stay capped; the fallback did not evict one.
		await expect(outbox.put({ messageId: recentSnowflake(20_002, at), channelId: "noisy" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
	});

	test("context-only fallback dispositions keep a separate per-channel budget", async () => {
		const at = Date.now() - 60_000;
		const now = Date.now();
		const completed = Array.from({ length: 9_999 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: `done-${index % 10}`,
			completed: true,
			completedAt: now,
		}));
		const fallback = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: recentSnowflake(20_000 + index, at),
			channelId: "noisy",
			completed: true,
			completedAt: now,
			declined: true,
			contextOnly: true,
		}));
		// Eight thousand context-only rows plus two thousand ordinary declined fences
		// exceed the ordinary global declined budget once combined; the dedicated
		// context-only budget must still accept a quiet channel's fallback.
		const otherFallback = Array.from({ length: 6_000 }, (_, index) => ({
			messageId: recentSnowflake(100_000 + index, at),
			channelId: `fallback-${index % 3}`,
			completed: true,
			declined: true,
			contextOnly: true,
		}));
		const ordinaryFences = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: recentSnowflake(200_000 + index, at),
			channelId: "fenced",
			completed: true,
			declined: true,
		}));
		await writeFile(path, JSON.stringify([...completed, ...fallback, ...otherFallback, ...ordinaryFences]));
		const outbox = new ImageOutbox(path);
		await expect(
			outbox.put({
				messageId: recentSnowflake(30_000, at),
				channelId: "noisy",
				completed: true,
				completedAt: now,
				declined: true,
				contextOnly: true,
			}),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		const quiet: PendingImage = {
			messageId: recentSnowflake(30_001, at),
			channelId: "quiet",
			completed: true,
			completedAt: now,
			declined: true,
			contextOnly: true,
		};
		await expect(outbox.put(quiet)).resolves.toBeUndefined();
		const authorized: PendingImage = {
			messageId: recentSnowflake(30_002, at),
			channelId: "authorized",
			request: { image: "prepared" },
		};
		await expect(outbox.put(authorized, { authorized: true })).resolves.toBeUndefined();
		expect(await outbox.get(authorized.messageId)).toEqual(authorized);
		const loaded = await outbox.load();
		expect(loaded.filter((entry) => entry.contextOnly === true)).toHaveLength(8_001);
		expect(loaded.filter((entry) => entry.declined === true && entry.contextOnly !== true)).toHaveLength(2_000);
	});

	test("declined fences are scoped per channel so one channel cannot deny another", async () => {
		const at = Date.now() - 60_000;
		const declined = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "noisy",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		}));
		await writeFile(path, JSON.stringify(declined));
		const outbox = new ImageOutbox(path);
		await expect(outbox.put({ messageId: recentSnowflake(20_000, at), channelId: "noisy" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		const other: PendingImage = { messageId: recentSnowflake(20_001, at), channelId: "quiet" };
		await expect(outbox.put(other)).resolves.toBeUndefined();
		expect(await outbox.get(other.messageId)).toEqual(other);
		await expect(
			outbox.put({ ...other, completed: true, completedAt: Date.now(), declined: true }),
		).resolves.toBeUndefined();
		expect((await outbox.load()).filter((entry) => entry.declined === true)).toHaveLength(2_001);
	});

	test("preflight-authorized declines cannot exceed the declined-fence count budget", async () => {
		const at = Date.now() - 60_000;
		const fences = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "channel",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		}));
		await writeFile(path, JSON.stringify(fences));
		const outbox = new ImageOutbox(path);
		for (let index = 0; index < 4; index++) {
			const id = recentSnowflake(20_000 + index, at);
			const admitted: PendingImage = { messageId: id, channelId: "channel", request: { image: "prepared" } };
			// Preflight-authorized work is still admitted past the full fence budget.
			await expect(outbox.put(admitted, { authorized: true })).resolves.toBeUndefined();
			const declined = {
				messageId: id,
				channelId: "channel",
				completed: true,
				completedAt: Date.now(),
				declined: true,
			};
			// Its decline completion must not grow the ordinary fence set past its hard bound.
			await expect(outbox.put(declined)).rejects.toBeInstanceOf(ImageOutboxCapacityError);
			// Overflow transfers to the bounded context-only budget instead of evicting a fence.
			await expect(outbox.put({ ...declined, contextOnly: true })).resolves.toBeUndefined();
		}
		const loaded = await outbox.load();
		expect(
			loaded.filter((entry) => entry.completed && entry.declined === true && entry.contextOnly !== true),
		).toHaveLength(2_000);
		expect(loaded.filter((entry) => entry.contextOnly === true)).toHaveLength(4);
		expect(loaded.find((entry) => entry.messageId === fences[0]!.messageId)).toEqual(fences[0]);
	});

	test("preflight-authorized admission reserves bounded capacity past a full fence budget", async () => {
		const at = Date.now() - 60_000;
		const fences = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "channel",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		}));
		await writeFile(path, JSON.stringify(fences));
		const outbox = new ImageOutbox(path);
		let admittedCount = 0;
		for (let index = 0; index < 100; index++) {
			try {
				await outbox.put(
					{
						messageId: recentSnowflake(20_000 + index, at),
						channelId: "channel",
						request: { image: "prepared" },
					},
					{ authorized: true },
				);
				admittedCount++;
			} catch (error) {
				expect(error).toBeInstanceOf(ImageOutboxCapacityError);
				break;
			}
		}
		expect(admittedCount).toBe(50);
		expect(await outbox.load()).toHaveLength(2_050);
	});

	test("preflight-authorized admission reserves the bounded global fence overflow share", async () => {
		const at = Date.now() - 60_000;
		const fences = Array.from({ length: 10_000 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: `c${index % 5}`,
			completed: true,
			declined: true,
		}));
		await writeFile(path, JSON.stringify(fences));
		const outbox = new ImageOutbox(path);
		let admittedCount = 0;
		for (let index = 0; index < 300; index++) {
			try {
				await outbox.put(
					{
						messageId: recentSnowflake(20_000 + index, at),
						channelId: "authorized",
						request: { image: "prepared" },
					},
					{ authorized: true },
				);
				admittedCount++;
			} catch (error) {
				expect(error).toBeInstanceOf(ImageOutboxCapacityError);
				break;
			}
		}
		expect(admittedCount).toBe(250);
		expect(await outbox.load()).toHaveLength(10_250);
	}, 20_000);

	test("preflight-authorized decline completion cannot bypass the byte budget", async () => {
		const at = Date.now() - 60_000;
		const rows = Array.from({ length: 300 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "dm",
			completed: true,
			completedAt: Date.now(),
			declined: true,
			dm: true,
			sourceText: "x".repeat(2_000),
		}));
		await writeFile(path, JSON.stringify(rows));
		const outbox = new ImageOutbox(path);
		const id = recentSnowflake(20_000, at);
		const admitted: PendingImage = { messageId: id, channelId: "dm", request: { image: "prepared" } };
		// The 300 rows exceed the 512 KiB channel share but fit the bounded reservation.
		await expect(outbox.put(admitted, { authorized: true })).resolves.toBeUndefined();
		await expect(
			outbox.put({
				messageId: id,
				channelId: "dm",
				completed: true,
				completedAt: Date.now(),
				declined: true,
				dm: true,
				sourceIdentity: "attachment",
				sourceText: "y".repeat(2_000),
			}),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect((await outbox.load()).filter((entry) => entry.declined === true)).toHaveLength(300);
	});

	test("preflight-authorized decline cannot transfer past the context-only budget", async () => {
		const at = Date.now() - 60_000;
		const fences = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "noisy",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		}));
		const contextOnly = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: recentSnowflake(10_000 + index, at),
			channelId: "noisy",
			completed: true,
			completedAt: Date.now(),
			declined: true,
			contextOnly: true,
		}));
		const legacyId = recentSnowflake(29_999, at);
		await writeFile(
			path,
			JSON.stringify([
				...fences,
				...contextOnly,
				{ messageId: legacyId, channelId: "noisy", request: { image: "prepared" } },
			]),
		);
		const outbox = new ImageOutbox(path);
		const freshId = recentSnowflake(30_000, at);
		// With both ordinary and context-only declined budgets exhausted, new authorized
		// admission and pending-to-authorized promotion are both refused fail-closed.
		await expect(
			outbox.put({ messageId: freshId, channelId: "noisy", request: { image: "prepared" } }, { authorized: true }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		await expect(outbox.put({ messageId: freshId, channelId: "noisy", preflight: "pending" })).resolves.toBeUndefined();
		await expect(
			outbox.put({ messageId: freshId, channelId: "noisy", preflight: "authorized" }, { authorized: true }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect(await outbox.get(freshId)).toEqual({ messageId: freshId, channelId: "noisy", preflight: "pending" });
		// A pre-existing over-budget row still cannot push either declined pool past its hard cap.
		await expect(
			outbox.put({ messageId: legacyId, channelId: "noisy", completed: true, completedAt: Date.now(), declined: true }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		await expect(
			outbox.put({
				messageId: legacyId,
				channelId: "noisy",
				completed: true,
				completedAt: Date.now(),
				declined: true,
				contextOnly: true,
			}),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		const loaded = await outbox.load();
		expect(loaded.filter((entry) => entry.contextOnly === true)).toHaveLength(2_000);
		expect(loaded.find((entry) => entry.messageId === fences[0]!.messageId)).toEqual(fences[0]);
		expect(loaded.find((entry) => entry.messageId === legacyId)).toMatchObject({ request: { image: "prepared" } });
	});

	test("pending-to-authorized promotion reserves declined capacity and holds it until disposition", async () => {
		const at = Date.now() - 60_000;
		const fences = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "noisy",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		}));
		const contextOnly = Array.from({ length: 1_999 }, (_, index) => ({
			messageId: recentSnowflake(10_000 + index, at),
			channelId: "noisy",
			completed: true,
			completedAt: Date.now(),
			declined: true,
			contextOnly: true,
		}));
		await writeFile(path, JSON.stringify([...fences, ...contextOnly]));
		const outbox = new ImageOutbox(path);
		const firstId = recentSnowflake(30_001, at);
		const secondId = recentSnowflake(30_002, at);
		const unengagedId = recentSnowflake(30_003, at);
		await outbox.put({ messageId: firstId, channelId: "noisy", preflight: "pending" });
		await outbox.put({ messageId: secondId, channelId: "noisy", preflight: "pending" });

		// Promoting the first pending row secures the single remaining context-only spillover slot.
		await expect(
			outbox.put({ messageId: firstId, channelId: "noisy", preflight: "authorized" }),
		).resolves.toBeUndefined();
		// A second promotion cannot exceed the remaining reserved capacity.
		await expect(
			outbox.put({ messageId: secondId, channelId: "noisy", preflight: "authorized" }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect(await outbox.get(secondId)).toEqual({ messageId: secondId, channelId: "noisy", preflight: "pending" });
		// A concurrent unengaged context-only decline cannot steal the in-flight authorized reservation.
		await expect(
			outbox.put({
				messageId: unengagedId,
				channelId: "noisy",
				completed: true,
				completedAt: Date.now(),
				declined: true,
				contextOnly: true,
			}),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		// When the authorized row itself declines, it consumes its reserved context-only slot.
		await expect(
			outbox.put({
				messageId: firstId,
				channelId: "noisy",
				completed: true,
				completedAt: Date.now(),
				declined: true,
				contextOnly: true,
			}),
		).resolves.toBeUndefined();
		const loaded = await outbox.load();
		expect(loaded.filter((entry) => entry.contextOnly === true)).toHaveLength(2_000);
		expect(loaded.find((entry) => entry.messageId === firstId)).toMatchObject({
			completed: true,
			declined: true,
			contextOnly: true,
		});
	});

	test("channel-specific spill reserves shared context-only capacity against other channels", async () => {
		const at = Date.now() - 60_000;
		const contextOnlyLimit = 1024 * 1024;
		const fences = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "noisy",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		}));
		const noisyId = recentSnowflake(30_001, at);
		const sharedBase = Array.from({ length: 6_000 }, (_, index) => ({
			messageId: recentSnowflake(10_000 + index, at),
			channelId: `shared-${index % 5}`,
			completed: true,
			completedAt: Date.now(),
			declined: true,
			contextOnly: true,
		}));
		const noiseProjection = Buffer.byteLength(
			JSON.stringify({
				messageId: noisyId,
				channelId: "noisy",
				completed: true,
				completedAt: Date.now(),
				declined: true,
				adapterDeclined: true,
				contextOnly: true,
			}),
			"utf8",
		);
		const baseBytes = sharedBase.reduce((total, entry) => total + Buffer.byteLength(JSON.stringify(entry), "utf8"), 0);
		const padRow = sharedBase[0];
		if (padRow === undefined) throw new Error("expected shared context-only base row");
		const paddingOverhead =
			Buffer.byteLength(JSON.stringify({ ...padRow, sourceText: "" }), "utf8") -
			Buffer.byteLength(JSON.stringify(padRow), "utf8");
		const padding = contextOnlyLimit - noiseProjection - baseBytes - paddingOverhead;
		expect(padding).toBeGreaterThan(0);
		const sharedContextOnly = sharedBase.map((entry, index) =>
			index === 0 ? { ...entry, sourceText: "x".repeat(padding) } : entry,
		);
		await writeFile(path, JSON.stringify([...fences, ...sharedContextOnly]));
		const outbox = new ImageOutbox(path);
		// The full per-channel fence quota makes this authorized row spill to a
		// context-only slot even though the global declined budget still has room.
		await expect(
			outbox.put({ messageId: noisyId, channelId: "noisy", request: { image: "prepared" } }, { authorized: true }),
		).resolves.toBeUndefined();
		// Another channel cannot consume the last shared context-only byte slot while
		// the noisy spill is reserved; otherwise its decline fallback would fail later.
		await expect(
			outbox.put({
				messageId: recentSnowflake(30_002, at),
				channelId: "other",
				completed: true,
				completedAt: Date.now(),
				declined: true,
				contextOnly: true,
			}),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		await expect(
			outbox.put({
				messageId: noisyId,
				channelId: "noisy",
				completed: true,
				completedAt: Date.now(),
				declined: true,
				adapterDeclined: true,
				contextOnly: true,
			}),
		).resolves.toBeUndefined();
		const loaded = await outbox.load();
		expect(loaded.filter((entry) => entry.contextOnly === true)).toHaveLength(6_001);
		expect(loaded.find((entry) => entry.messageId === noisyId)).toMatchObject({
			completed: true,
			declined: true,
			contextOnly: true,
		});
	});

	test("pending-to-authorized promotions enforce the bounded per-channel preflight reserve", async () => {
		const at = Date.now() - 60_000;
		const fences = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "channel",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		}));
		await writeFile(path, JSON.stringify(fences));
		const outbox = new ImageOutbox(path);
		let promoted = 0;
		for (let index = 0; index < 60; index++) {
			const id = recentSnowflake(20_000 + index, at);
			await outbox.put({ messageId: id, channelId: "channel", preflight: "pending" });
			try {
				await outbox.put(
					{ messageId: id, channelId: "channel", preflight: "authorized", request: { image: "prepared" } },
					{ authorized: true },
				);
				promoted++;
			} catch (error) {
				expect(error).toBeInstanceOf(ImageOutboxCapacityError);
				break;
			}
		}
		expect(promoted).toBe(50);
	});

	test("declined fences do not consume the completed evidence cap", async () => {
		const at = Date.now() - 60_000;
		const base = 1571558400000000000n;
		const completed = Array.from({ length: 9_999 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: `channel-${index % 10}`,
			completed: true,
			completedAt: Date.now(),
		}));
		const declined = {
			messageId: recentSnowflake(9_999, at),
			channelId: "channel-0",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		};
		await writeFile(path, JSON.stringify([...completed, declined]));
		const outbox = new ImageOutbox(path);
		const admitted: PendingImage = { messageId: recentSnowflake(20_000, at), channelId: "channel-0" };
		// The completed cap still has one slot: the declined fence is outside it.
		await expect(outbox.put(admitted)).resolves.toBeUndefined();
		expect(await outbox.get(admitted.messageId)).toEqual(admitted);
		expect((await outbox.load()).filter((entry) => entry.completed && entry.declined !== true)).toHaveLength(9_999);
	});

	test("declined fences are compacted by the replay horizon, never by count", async () => {
		const at = Date.now() - 60_000;
		const recent = Array.from({ length: 2_500 }, (_, index) => ({
			messageId: recentSnowflake(index, at),
			channelId: "channel",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		}));
		const expired = {
			// 2019: outside every 30-day rewind floor, so no restore can rediscover it.
			messageId: "123456789012345685",
			channelId: "channel",
			completed: true,
			completedAt: Date.now(),
			declined: true,
		};
		await writeFile(path, JSON.stringify([expired, ...recent]));
		const outbox = new ImageOutbox(path);
		const loaded = await outbox.load();
		expect(loaded.filter((entry) => entry.declined === true)).toEqual(recent);
		// An overfull legacy journal preserves every still-replayable fence and stops
		// growing through admission backpressure instead of evicting one. The overfull
		// channel's legacy rows stay confined to its own share.
		await expect(outbox.put({ messageId: recentSnowflake(20_000, at), channelId: "channel" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		await expect(
			outbox.put({ messageId: recentSnowflake(20_001, at), channelId: "other-channel" }),
		).resolves.toBeUndefined();
		expect((await outbox.load()).filter((entry) => entry.declined === true)).toHaveLength(2_500);
	});

	test("refuses a new unresolved intent past the admission bound", async () => {
		const base = 123456789012345600n;
		const entries = Array.from({ length: 1_000 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: "channel",
			request: { image: "prepared" },
		}));
		await writeFile(
			path,
			JSON.stringify([...entries, { messageId: String(base + 1_000n), channelId: "channel", terminal: true }]),
		);
		const outbox = new ImageOutbox(path);
		await expect(
			outbox.put({ messageId: String(base + 2_000n), channelId: "channel", request: { image: "prepared" } }),
		).rejects.toThrow("admission bound");
		// An existing intent and a terminal row on another channel are still admitted.
		await outbox.put({ ...entries[0]!, failureAt: Date.now() });
		await outbox.put({ messageId: String(base + 2_001n), channelId: "other-channel", terminal: true, audited: true });
	});

	test("unresolved requests share a byte budget that never blocks updates to admitted ones", async () => {
		const row = (index: number, bytes: number): PendingImage => ({
			messageId: recentSnowflake(index),
			channelId: `channel-${index}`,
			request: { payload: "x".repeat(bytes) },
		});
		const half = MAX_UNRESOLVED_IMAGE_BYTES / 2;
		const outbox = new ImageOutbox(path);
		const first = row(1, half - 1024);
		await outbox.put(first);
		await outbox.put(row(2, half - 1024));
		await expect(outbox.put(row(3, 4096))).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		// A replacement is charged for its new size and leaves the admitted request intact.
		await expect(outbox.put({ ...first, request: row(1, half + 4096).request })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
		expect(await outbox.get(first.messageId)).toEqual(first);

		// Retry bookkeeping lands even on a journal that is already over the budget.
		const over = row(4, MAX_UNRESOLVED_IMAGE_BYTES + 1024);
		await writeFile(path, JSON.stringify([over]));
		const full = new ImageOutbox(path);
		await full.put({ ...over, failureAt: 1 });
		expect(await full.get(over.messageId)).toMatchObject({ failureAt: 1 });
		// Finishing the oversized request frees the budget for new ones.
		await full.put({ messageId: over.messageId, channelId: over.channelId, completed: true });
		await full.put(row(5, 4096));
	}, 30_000);

	test("terminal audit rows are retained and only bind admission at the evidence cap", async () => {
		const base = 1571558400000000000n;
		const below = Array.from({ length: 10 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: "channel",
			terminal: true,
			audited: true,
		}));
		await writeFile(path, JSON.stringify(below));
		const outbox = new ImageOutbox(path);
		const pending = { messageId: String(base + 2_000n), channelId: "channel" };
		await outbox.put(pending);
		expect(await outbox.get(pending.messageId)).toEqual(pending);

		const full = Array.from({ length: 500 }, (_, index) => ({
			messageId: String(base + 10_000n + BigInt(index)),
			channelId: "channel",
			terminal: true,
			audited: true,
		}));
		await writeFile(path, JSON.stringify(full));
		const bounded = new ImageOutbox(path);
		await expect(bounded.put({ messageId: String(base + 3_000n), channelId: "channel" })).rejects.toThrow(
			"admission bound",
		);
		await expect(bounded.put({ messageId: String(base + 3_001n), channelId: "other" })).resolves.toBeUndefined();
		expect((await bounded.load()).filter((entry) => entry.terminal)).toHaveLength(500);
	});

	test("a restored overfull journal preserves every unresolved id on load and on update", async () => {
		const base = 1571558400000000000n;
		const ids = (count: number) => Array.from({ length: count }, (_, index) => String(base + BigInt(index)));
		const rows = (count: number) =>
			ids(count).map((messageId) => ({ messageId, channelId: "channel", request: { image: "prepared" } }));
		const persistedIds = async () =>
			(JSON.parse(await readFile(path, "utf8")) as Array<{ messageId: string }>).map((entry) => entry.messageId);

		for (const count of [1_000, 1_001]) {
			await writeFile(path, JSON.stringify(rows(count)));
			const outbox = new ImageOutbox(path);
			// Loading must not evict a row the admission bound protects: dropping the oldest
			// intent here would silently lose an image the gateway already accepted.
			expect((await outbox.load()).map((entry) => entry.messageId)).toEqual(ids(count));
			// An admitted intent keeps its exact journal slot while it records progress.
			await expect(outbox.put({ ...rows(count)[0]!, failureAt: Date.now() })).resolves.toBeUndefined();
			expect(await persistedIds()).toEqual(ids(count));
			// A refusal writes nothing: no eviction, no reordering, no dropped evidence.
			await expect(
				outbox.put({ messageId: String(base + 50_000n), channelId: "channel", request: { image: "prepared" } }),
			).rejects.toBeInstanceOf(ImageOutboxCapacityError);
			expect(await persistedIds()).toEqual(ids(count));
		}
	});

	test("a restored journal preserves every terminal id at the per-channel and global evidence caps", async () => {
		const base = 1571558400000000000n;
		const terminal = (channelId: string, start: bigint, count: number) =>
			Array.from({ length: count }, (_, index) => ({
				messageId: String(start + BigInt(index)),
				channelId,
				terminal: true,
				audited: true,
			}));

		// Per channel: 500 rows is the exact cap and must survive load and later updates.
		const perChannel = terminal("channel-a", base, 500);
		const workRow: PendingImage = { messageId: String(base + 20_000n), channelId: "channel-a" };
		await writeFile(path, JSON.stringify([...perChannel, workRow]));
		const perChannelOutbox = new ImageOutbox(path);
		expect((await perChannelOutbox.load()).filter((entry) => entry.terminal)).toHaveLength(500);
		await expect(perChannelOutbox.put({ ...workRow, failureAt: Date.now() })).resolves.toBeUndefined();
		expect((await perChannelOutbox.load()).filter((entry) => entry.terminal)).toHaveLength(500);
		expect(await perChannelOutbox.get(perChannel[0]!.messageId)).toMatchObject({ terminal: true, audited: true });
		await expect(
			perChannelOutbox.put({ messageId: String(base + 30_000n), channelId: "channel-a" }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect((await perChannelOutbox.load()).filter((entry) => entry.terminal)).toHaveLength(500);

		// Global: 10_000 terminal rows spread below the per-channel cap must survive too.
		const channels = Array.from({ length: 20 }, (_, index) => `global-${index}`);
		const globalTerminal = channels.flatMap((channelId, index) =>
			terminal(channelId, base + 100_000n + BigInt(index * 500), 500),
		);
		const globalWork: PendingImage = { messageId: String(base + 40_000n), channelId: "global-work" };
		await writeFile(path, JSON.stringify([...globalTerminal, globalWork]));
		const globalOutbox = new ImageOutbox(path);
		expect((await globalOutbox.load()).filter((entry) => entry.terminal)).toHaveLength(10_000);
		expect(await globalOutbox.get(globalTerminal[globalTerminal.length - 1]!.messageId)).toMatchObject({
			terminal: true,
		});
		await expect(globalOutbox.put({ ...globalWork, failureAt: Date.now() })).resolves.toBeUndefined();
		await expect(
			globalOutbox.put({ messageId: String(base + 50_000n), channelId: "global-work" }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect((await globalOutbox.load()).filter((entry) => entry.terminal)).toHaveLength(10_000);
	});

	test("restored rows settle even when the channel's terminal evidence is already over cap", async () => {
		const at = Date.now() - 60_000;
		const base = 1571558400000000000n;
		const terminal = Array.from({ length: 500 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: "channel",
			terminal: true,
			audited: true,
		}));
		const restoredId = recentSnowflake(20_000, at);
		await writeFile(
			path,
			JSON.stringify([
				...terminal,
				{ messageId: restoredId, channelId: "channel", completed: true, completedAt: Date.now() },
			]),
		);
		const outbox = new ImageOutbox(path);
		await outbox.invalidateCompleted(() => true);
		// Restored rows predate the admission reservation and keep the restored-overfull
		// contract: they settle, while new admissions stay refused once over cap.
		await expect(
			outbox.put({ messageId: restoredId, channelId: "channel", terminal: true, audited: true }),
		).resolves.toBeUndefined();
		expect((await outbox.load()).filter((entry) => entry.terminal)).toHaveLength(501);
		await expect(outbox.put({ messageId: recentSnowflake(20_001, at), channelId: "channel" })).rejects.toBeInstanceOf(
			ImageOutboxCapacityError,
		);
	});

	test("the last free work slot admits and the next intent is refused", async () => {
		const base = 1571558400000000000n;
		await writeFile(
			path,
			JSON.stringify(
				Array.from({ length: 999 }, (_, index) => ({
					messageId: String(base + BigInt(index)),
					// Two channels keep each per-channel evidence reservation below its cap.
					channelId: index < 500 ? "channel-a" : "channel-b",
					request: { image: "prepared" },
				})),
			),
		);
		const outbox = new ImageOutbox(path);
		const last: PendingImage = {
			messageId: String(base + 10_000n),
			channelId: "channel-b",
			request: { image: "prepared" },
		};
		// The bound is a count of intents, so the 1000th still fits.
		await expect(outbox.put(last)).resolves.toBeUndefined();
		expect((await outbox.load()).filter((entry) => !entry.completed && !entry.terminal)).toHaveLength(1_000);
		await expect(
			outbox.put({ messageId: String(base + 10_001n), channelId: "channel", request: { image: "prepared" } }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect((await outbox.load()).filter((entry) => !entry.completed && !entry.terminal)).toHaveLength(1_000);
	});

	test("the last free parked slot admits and the next parked intent is refused", async () => {
		const base = 1571558400000000000n;
		const parked = (channelId: string, start: bigint, count: number): PendingImage[] =>
			Array.from({ length: count }, (_, index) => ({
				messageId: String(start + BigInt(index)),
				channelId,
				deferred: true,
			}));

		// Per channel: the 50th parked row is the last one a channel may hold.
		await writeFile(path, JSON.stringify(parked("parked-a", base, 49)));
		const perChannel = new ImageOutbox(path);
		await expect(
			perChannel.put({ messageId: String(base + 10_000n), channelId: "parked-a", deferred: true }),
		).resolves.toBeUndefined();
		await expect(
			perChannel.put({ messageId: String(base + 10_001n), channelId: "parked-a", deferred: true }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect((await perChannel.load()).filter((entry) => entry.deferred === true)).toHaveLength(50);

		// Global: 250 parked rows are the whole parked pool, however they are spread.
		const spread = Array.from({ length: 5 }, (_, channel) =>
			parked(`parked-${channel}`, base + 100_000n + BigInt(channel * 50), 50),
		).flat();
		await writeFile(path, JSON.stringify(spread));
		const global = new ImageOutbox(path);
		await expect(
			global.put({ messageId: String(base + 20_000n), channelId: "parked-new", deferred: true }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		// Re-marking an already parked row is a retry, not a new occupant.
		await expect(global.put({ ...(spread[0] as PendingImage) })).resolves.toBeUndefined();
		expect((await global.load()).filter((entry) => entry.deferred === true)).toHaveLength(250);
	});

	test("promoting a parked row is charged to the work pool without losing its durable intent", async () => {
		const base = 1571558400000000000n;
		const work = Array.from({ length: 999 }, (_, index) => ({
			messageId: String(base + BigInt(index)),
			channelId: "channel",
			request: { image: "prepared" },
		}));
		const parked: PendingImage[] = ["parked-a", "parked-b"].map((channelId, index) => ({
			messageId: String(base + 10_000n + BigInt(index)),
			channelId,
			deferred: true,
		}));
		const evidence = Array.from({ length: 500 }, (_, index) => ({
			messageId: String(base + 20_000n + BigInt(index)),
			channelId: "channel",
			terminal: true,
			audited: true,
		}));
		await writeFile(path, JSON.stringify([...work, ...parked, ...evidence]));
		const outbox = new ImageOutbox(path);
		// Terminal evidence at its cap must not block a promotion: the parked row is already an
		// admitted intent, and the evidence it would wait for can never be evicted here.
		const promoted: PendingImage = {
			messageId: parked[0]!.messageId,
			channelId: parked[0]!.channelId,
			request: { image: "prepared" },
		};
		await expect(outbox.put(promoted)).resolves.toBeUndefined();
		expect(await outbox.get(promoted.messageId)).toEqual(promoted);
		// The work pool is exactly full now, so the next promotion keeps its parked row instead
		// of losing the intent or turning it terminal.
		await expect(
			outbox.put({ messageId: parked[1]!.messageId, channelId: parked[1]!.channelId, request: { image: "prepared" } }),
		).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		expect(await outbox.get(parked[1]!.messageId)).toMatchObject({ deferred: true });
		// Making room lets the same promotion through with the same durable id.
		await outbox.remove(String(base));
		await expect(
			outbox.put({ messageId: parked[1]!.messageId, channelId: parked[1]!.channelId, request: { image: "prepared" } }),
		).resolves.toBeUndefined();
		expect(await outbox.get(parked[1]!.messageId)).toEqual({
			messageId: parked[1]!.messageId,
			channelId: parked[1]!.channelId,
			request: { image: "prepared" },
		});
	});

	test("restoring a completed row keeps its resolved destination origin and replay evidence", async () => {
		const outbox = new ImageOutbox(path);
		const origin = {
			platform: "discord" as const,
			kind: "thread" as const,
			conversationId: "thread-image",
			parentId: "channel-1",
			threadVisibility: "private" as const,
		};
		const id = "123456789012345684";
		await outbox.put({
			messageId: id,
			channelId: "channel-1",
			completed: true,
			completedAt: 1,
			origin,
			sourceIdentity: "attachment-1",
			sourceText: "describe this",
		});
		await outbox.invalidateCompleted(() => true);
		expect(await new ImageOutbox(path).load()).toEqual([
			{
				messageId: id,
				channelId: "channel-1",
				origin,
				sourceIdentity: "attachment-1",
				sourceText: "describe this",
				restored: true,
			},
		]);
	});

	test("a restore does not replay a completed DM beyond the replay horizon", async () => {
		const outbox = new ImageOutbox(path);
		// An already-delivered DM older than the horizon cannot be rediscovered by the
		// restore's rewind, so replaying it would post a duplicate turn instead of
		// restoring lost work. It stays completion evidence until reclamation drops it.
		const aged = {
			messageId: recentSnowflake(1, Date.now() - 31 * 24 * 60 * 60 * 1000),
			channelId: "old-dm",
			completed: true,
			completedAt: Date.now() - 40 * 24 * 60 * 60 * 1000,
			dm: true,
			sourceIdentity: "attachment-1",
		};
		const recent = {
			messageId: recentSnowflake(2),
			channelId: "recent-dm",
			completed: true,
			completedAt: 1,
			dm: true,
			sourceIdentity: "attachment-2",
		};
		await outbox.put(aged);
		await outbox.put(recent);
		await outbox.invalidateCompleted(() => true);
		expect(await new ImageOutbox(path).load()).toEqual([
			aged,
			{
				messageId: recent.messageId,
				channelId: recent.channelId,
				sourceIdentity: recent.sourceIdentity,
				dm: true,
				restored: true,
			},
		]);
	});

	test("restoring completion tombstones preserves declined rows as fences", async () => {
		const outbox = new ImageOutbox(path);
		const dm = {
			messageId: recentSnowflake(1),
			channelId: "dm-1",
			completed: true,
			completedAt: 1,
			declined: true,
			dm: true,
			sourceText: "describe this",
		};
		const guild = {
			messageId: recentSnowflake(2),
			channelId: "channel-1",
			completed: true,
			completedAt: 1,
			declined: true,
		};
		await outbox.put(dm);
		await outbox.put(guild);
		await outbox.invalidateCompleted(() => false);
		expect(await new ImageOutbox(path).load()).toEqual([dm, guild]);
	});

	test("close rejects post-close writes without changing the journal", async () => {
		const outbox = new ImageOutbox(path);
		const existing: PendingImage = { messageId: recentSnowflake(1), channelId: "channel-1", preflight: "pending" };
		const late: PendingImage = { messageId: recentSnowflake(2), channelId: "channel-1", preflight: "authorized" };
		await outbox.put(existing);
		await outbox.close();
		await expect(outbox.put(late)).rejects.toThrow("closed");
		await expect(outbox.remove(existing.messageId)).rejects.toThrow("closed");
		expect(await new ImageOutbox(path).load()).toEqual([existing]);
	});

	test("close drains operations accepted before close before resolving", async () => {
		const outbox = new ImageOutbox(path);
		const entries: PendingImage[] = Array.from({ length: 8 }, (_, index) => ({
			messageId: recentSnowflake(index + 1),
			channelId: `channel-${index}`,
			preflight: "pending",
		}));
		const writes = entries.map((entry) => outbox.put(entry));
		const closing = outbox.close();
		await Promise.all(writes);
		await closing;
		const loaded = await new ImageOutbox(path).load();
		expect(loaded.map((entry) => entry.messageId).sort()).toEqual(entries.map((entry) => entry.messageId).sort());
		await expect(
			outbox.put({ messageId: recentSnowflake(99), channelId: "late", preflight: "pending" }),
		).rejects.toThrow("closed");
	});
});

test("a directory fsync EIO fails admission while an unsupported sync degrades", async () => {
	const eio = Object.assign(new Error("EIO: i/o error, fsync"), { code: "EIO" });
	const failing = async () =>
		({
			sync: async () => {
				throw eio;
			},
			close: async () => {},
		}) as never;
	await expect(syncDirectory("/tmp", failing as never)).rejects.toThrow("EIO");

	const unsupported = async () =>
		({
			sync: async () => {
				throw Object.assign(new Error("EINVAL: invalid argument"), { code: "EINVAL" });
			},
			close: async () => {},
		}) as never;
	await expect(syncDirectory("/tmp", unsupported as never)).resolves.toBeUndefined();
});
