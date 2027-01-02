import { afterEach, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { AsideBridge, type ForwardingRuntime } from "../src/bridge";

const cleanups: (() => unknown)[] = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

function fixture(states: Record<string, string>, forward: readonly string[] = ["sleep", "30"]) {
	const dir = mkdtempSync(join(tmpdir(), "fleet-bridge-"));
	// Stands in for `aside mcp`: echoes what it is sent.
	const aside = join(dir, "aside");
	writeFileSync(aside, "#!/bin/sh\nexec cat\n");
	chmodSync(aside, 0o755);
	const prepared: string[] = [];
	const runtime = {
		list: async () => Object.entries(states).map(([name, state]) => ({ name, state })),
		exec: async (name: string) => {
			prepared.push(name);
			return { exitCode: states[name] === "running" ? 0 : 1, stdout: "", stderr: "" };
		},
		forwardCommand: () => forward,
	} as unknown as ForwardingRuntime;
	const bridge = new AsideBridge(runtime, aside, dir);
	cleanups.push(
		() => rmSync(dir, { recursive: true, force: true }),
		() => bridge.stop(),
	);
	return { bridge, dir, prepared, states };
}

test("running gajaes connect without setup and stopped ones are dropped", async () => {
	const { bridge, prepared, states } = fixture({ red: "running", blue: "stopped" });
	await Promise.all([bridge.reconcile(), bridge.reconcile()]);
	expect(prepared).toEqual(["red"]);
	expect([bridge.connected("red"), bridge.connected("blue")]).toEqual([true, false]);
	states.red = "stopped";
	await bridge.reconcile();
	expect(bridge.connected("red")).toBe(false);
});

test("a tunnel that died, as after a VM restart, is opened again", async () => {
	const { bridge, prepared } = fixture({ red: "running" }, ["true"]);
	await bridge.reconcile();
	await Bun.sleep(50);
	expect(bridge.connected("red")).toBe(false);
	await bridge.reconcile();
	expect(prepared).toEqual(["red", "red"]);
});

test("a changed engine is registered again although the tunnel was alive", async () => {
	const { bridge, prepared } = fixture({ red: "running", blue: "running" });
	await bridge.reconcile();
	await bridge.reconnect("red");
	expect(prepared).toEqual(["red", "blue", "red"]);
	expect(bridge.connected("red")).toBe(true);
	await bridge.setEnabled(false);
	await bridge.reconnect("red");
	expect(bridge.connected("red")).toBe(false);
});

test("a message larger than the socket buffer arrives intact", async () => {
	const { bridge, dir } = fixture({});
	await bridge.reconcile();
	const payload = Buffer.alloc(3_000_000, "abcdefg");
	let received = Buffer.alloc(0);
	const done = Promise.withResolvers<void>();
	let rest: Uint8Array = payload;
	const send = (socket: Bun.Socket) => {
		rest = rest.subarray(Math.max(0, socket.write(rest)));
	};
	const client = await Bun.connect({
		unix: join(dir, "aside.sock"),
		socket: {
			open: send,
			drain: send,
			data(_socket, chunk) {
				received = Buffer.concat([received, chunk]);
				if (received.length >= payload.length) done.resolve();
			},
		},
	});
	await done.promise;
	client.end();
	expect(received.equals(payload)).toBe(true);
});

test("turning it off disconnects, closes the socket, and stays off", async () => {
	const { bridge, dir } = fixture({ red: "running" });
	await bridge.reconcile();
	await bridge.setEnabled(false);
	expect(bridge.connected("red")).toBe(false);
	expect(existsSync(join(dir, "aside.sock"))).toBe(false);
	await bridge.reconcile();
	expect(bridge.connected("red")).toBe(false);
});
