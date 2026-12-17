import { afterEach, expect, test } from "bun:test";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DeliveryService } from "../src/delivery/delivery";
import { Store } from "../src/store";

let home = "";
let child: ReturnType<typeof Bun.spawn> | undefined;
afterEach(async () => {
	child?.kill();
	if (child) await child.exited;
	child = undefined;
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
});
async function start() {
	const socket = join(home, "gateway.sock");
	// Channels are `closed` by default now, so this fixture has to say which gate it
	// is testing: the subject here is crash recovery, not engagement.
	await Bun.write(
		join(home, "config.json"),
		JSON.stringify({ schemaVersion: 1, channels: { channel: { engagement: "open" } } }),
	);
	child = Bun.spawn({
		cmd: ["bun", "packages/gateway/test/daemon-entry.ts"],
		cwd: join(import.meta.dir, "../../.."),
		env: { ...process.env, GAJAEWAY_HOME: home },
		stdout: "ignore",
		stderr: "inherit",
	});
	return connectWhenReady(() => client(socket));
}

// SIGKILL can leave a stale socket. Keep the actual connection instead of
// closing a probe and racing the daemon's socket replacement on reconnect.
async function connectWhenReady<T>(connect: () => Promise<T>): Promise<T> {
	for (let attempt = 1; ; attempt++) {
		try {
			return await connect();
		} catch (error) {
			const code = (error as NodeJS.ErrnoException).code;
			if (attempt >= 300 || (code !== "ENOENT" && code !== "ECONNREFUSED")) throw error;
			await Bun.sleep(10);
		}
	}
}
async function client(socketPath: string) {
	const frames: any[] = [];
	let buffered = "";
	const socket = await Bun.connect({
		unix: socketPath,
		socket: {
			data(_socket, data) {
				buffered += Buffer.from(data).toString();
				const lines = buffered.split("\n");
				buffered = lines.pop() ?? "";
				for (const line of lines) if (line) frames.push(JSON.parse(line));
			},
		},
	});
	const send = (value: unknown) => socket.write(`${JSON.stringify(value)}\n`);
	send({
		v: "0.1",
		type: "hello",
		payload: { supportedVersions: ["0.1"], adapter: { platform: "discord" } },
	});
	return { frames, send, close: () => socket.end() };
}
async function waitFor(frames: any[], predicate: (frame: any) => boolean) {
	for (let i = 0; i < 200; i++) {
		const frame = frames.find(predicate);
		if (frame) return frame;
		await Bun.sleep(10);
	}
	throw new Error("timed out waiting for frame");
}
test("daemon restart retains the first connected client after stale and missing socket errors", async () => {
	const errors = ["ECONNREFUSED", "ENOENT"];
	const connected = {};
	let attempts = 0;
	const result = await connectWhenReady(async () => {
		const code = errors[attempts++];
		if (code) throw Object.assign(new Error(code), { code });
		return connected;
	});
	expect(result).toBe(connected);
	expect(attempts).toBe(3);
});

test("inflight platform delivery is duplicate-labeled after a process crash", async () => {
	// The gateway resolves the persona workspace to its canonical path (#396); on
	// macOS tmpdir() sits behind the /var -> /private/var symlink.
	home = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-crash-")));
	const first = await start();
	first.send({
		v: "0.1",
		type: "request",
		id: "send",
		verb: "chat.send",
		params: {
			origin: { platform: "discord", kind: "channel", conversationId: "channel" },
			text: "hello",
			engagement: { mentioned: true, group: true, authorId: "user" },
		},
	});
	const event = await waitFor(first.frames, (frame) => frame.type === "event" && frame.event === "chat.message");
	const deliveryId = event.payload.deliveryId;
	child?.kill("SIGKILL");
	if (child) await child.exited;
	child = undefined;
	first.close();
	// The child must have obtained ownership through the real SessionPort create
	// path. Reopening here only inspects; it never initializes or adopts authority.
	const database = await Store.open(join(home, "gateway.db"));
	try {
		const authority = database.inspectBrokerAuthority().authority;
		// The agent dir comes only from gateway config, which defaults to the home's private broker dir.
		expect(authority?.canonicalAgentDir).toBe(join(await realpath(home), "broker", "agent"));
		if (!authority) throw new Error("child did not initialize broker authority");
		const delivery = new DeliveryService(database).get(deliveryId);
		expect(delivery?.state).toBe("inflight");
		if (!delivery) throw new Error("child did not persist the delivery");
		const binding = database.bindings.getSessionRecord(delivery.originKey);
		if (!binding?.sessionId) throw new Error("child did not persist the created session");
		expect(database.bindings.assertOwnedSession(binding.sessionId, join(home, "workspace"), authority)).toMatchObject({
			originKey: delivery.originKey,
			epoch: binding.epoch,
		});
	} finally {
		database.close();
	}
	const second = await start();
	const redelivery = await waitFor(second.frames, (frame) => frame.type === "event" && frame.event === "chat.message");
	expect(redelivery.payload).toMatchObject({ deliveryId, redelivered: true, duplicateWarning: true });
	second.send({ v: "0.1", type: "request", id: "confirm", verb: "delivery.confirm", params: { deliveryId } });
	await waitFor(second.frames, (frame) => frame.id === "confirm");
	second.send({ v: "0.1", type: "request", id: "status", verb: "gateway.status" });
	const status = await waitFor(second.frames, (frame) => frame.id === "status");
	expect(status.result.delivery.pending).toBe(0);
	second.close();
});
