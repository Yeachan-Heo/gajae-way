import { afterEach, expect, mock, test } from "bun:test";
import {
	chmodSync,
	existsSync,
	mkdirSync,
	mkdtempSync,
	readFileSync,
	rmSync,
	symlinkSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { GUEST_PATH } from "../src/login";
import type { GajaeRuntime } from "../src/runtime";
import { startScreen, stopScreen } from "../src/screen";
import startScript from "../src/screen/start.sh" with { type: "text" };
import { startViewer } from "../src/screen/viewer-state";

const cleanups: (() => void)[] = [];
afterEach(() => {
	for (const cleanup of cleanups.splice(0)) cleanup();
});

function executable(path: string, body: string): void {
	writeFileSync(path, body);
	chmodSync(path, 0o755);
}

function setup() {
	const root = mkdtempSync(join(tmpdir(), "fleet-screen-"));
	const home = join(root, "home");
	const browsers = join(root, "browsers");
	const bin = join(root, "bin");
	const chrome = join(browsers, "chromium-1", "chrome-linux", "chrome");
	mkdirSync(home);
	mkdirSync(bin);
	mkdirSync(join(browsers, "chromium-1", "chrome-linux"), { recursive: true });
	executable(chrome, "#!/bin/sh\nexit 0\n");
	executable(
		join(bin, "sudo"),
		`#!/bin/sh
if [ "$1" = "apt-get" ] && [ "$2" = "update" ]; then
	: > "$SCREEN_TEST/install-started"
	while [ ! -e "$SCREEN_TEST/release-install" ]; do sleep 0.02; done
fi
if [ "$1" = "tee" ]; then cat > /dev/null; fi
exit 0
`,
	);
	executable(
		join(bin, "pkill"),
		`#!/bin/sh
echo "pkill $*" >> "$SCREEN_TEST/pkill.log"
if [ -f "$SCREEN_TEST/xvnc.pid" ]; then
	kill "$(cat "$SCREEN_TEST/xvnc.pid")" 2>/dev/null || true
	rm -f "$SCREEN_TEST/xvnc.pid"
fi
exit 0
`,
	);
	executable(
		join(bin, "pgrep"),
		`#!/bin/sh
for name; do :; done
[ "$name" = Xvnc ] && [ -f "$SCREEN_TEST/xvnc.pid" ] && kill -0 "$(cat "$SCREEN_TEST/xvnc.pid")" 2>/dev/null
`,
	);
	executable(join(bin, "xset"), "#!/bin/sh\nexit 0\n");
	executable(join(bin, "feh"), "#!/bin/sh\nexit 0\n");
	executable(join(bin, "openbox"), "#!/bin/sh\nexit 0\n");
	executable(join(bin, "tint2"), "#!/bin/sh\nexit 0\n");
	executable(
		join(bin, "Xvnc"),
		`#!/bin/sh
echo "Xvnc $*" >> "$SCREEN_TEST/launch.log"
echo $$ > "$SCREEN_TEST/xvnc.pid"
path=""
while [ $# -gt 0 ]; do
	if [ "$1" = "-rfbunixpath" ]; then path="$2"; shift; fi
	shift
done
SCREEN_SOCK="$path" exec ${process.execPath} -e '
import net from "node:net";
const server = net.createServer();
server.listen(process.env.SCREEN_SOCK);
setTimeout(() => process.exit(0), 30000);
'
`,
	);
	const env = {
		HOME: home,
		BROWSERS: browsers,
		SCREEN_TEST: root,
		PATH: `${bin}:${process.env.PATH ?? ""}`,
	};
	const exec = async (_name: string, command: readonly string[], stdin?: string) => {
		const child = Bun.spawn([...command], {
			stdin: stdin === undefined ? "ignore" : new TextEncoder().encode(stdin),
			stdout: "pipe",
			stderr: "pipe",
			env: { ...process.env, ...env },
		});
		const [stdout, stderr, exitCode] = await Promise.all([
			new Response(child.stdout).text(),
			new Response(child.stderr).text(),
			child.exited,
		]);
		return { exitCode, stdout, stderr };
	};
	const runtime = { exec } as unknown as GajaeRuntime;
	cleanups.push(() => {
		const pid = join(root, "xvnc.pid");
		if (existsSync(pid)) {
			try {
				const child = Number(readFileSync(pid, "utf8"));
				if (Number.isInteger(child)) process.kill(child, "SIGKILL");
			} catch {
				// The stub already left.
			}
		}
		rmSync(root, { recursive: true, force: true });
	});
	const read = (file: string) => (existsSync(join(root, file)) ? readFileSync(join(root, file), "utf8") : "");
	const launched = () => read("launch.log");
	return { root, home, browsers, env, exec, runtime, launched, stopped: () => read("pkill.log") };
}

async function waitFor(check: () => boolean): Promise<void> {
	for (let attempt = 0; attempt < 200; attempt += 1) {
		if (check()) return;
		await Bun.sleep(10);
	}
	throw new Error("timed out waiting for the guest");
}

// The scripts run in a Linux guest and need flock and setsid, which macOS does not have.
const guestTest = test.skipIf(process.platform !== "linux");

const runStartScript = (runtime: GajaeRuntime, stops: string) =>
	runtime.exec("red", ["sh", "-c", `${GUEST_PATH}${startScript}`, "sh", stops], "");

// The host holds each guest step in a gate so a stop or another fleet process can interleave.
function gated(exec: ReturnType<typeof setup>["exec"], marker: string) {
	let reached!: () => void;
	let release!: () => void;
	const at = new Promise<void>((resolve) => {
		reached = resolve;
	});
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	const runtime = {
		exec: async (name: string, command: readonly string[], stdin?: string) => {
			if (command[2]?.includes(marker)) {
				reached();
				await gate;
			}
			return exec(name, command, stdin);
		},
	} as unknown as GajaeRuntime;
	return { runtime, at, release };
}

guestTest("stopping from another process before the install takes the lock cancels the pending start", async () => {
	const { browsers, exec, launched } = setup();
	writeFileSync(join(browsers, ".complete"), "");
	const { runtime: runtimeA, at, release } = gated(exec, "apt-get update");
	const runtimeB = { exec } as unknown as GajaeRuntime;
	const starting = startScreen(runtimeA, "red");
	await at;
	await stopScreen(runtimeB, "red");
	release();
	expect(await starting).toBe(false);
	expect(launched()).toBe("");
});

guestTest("stopping from another process while the screen installs cancels the launch", async () => {
	const { root, exec, launched } = setup();
	const runtimeA = { exec } as unknown as GajaeRuntime;
	const runtimeB = { exec } as unknown as GajaeRuntime;
	const starting = startScreen(runtimeA, "red");
	await waitFor(() => existsSync(join(root, "install-started")));

	const before = Date.now();
	await stopScreen(runtimeB, "red");
	// Stopping does not wait for the long install, but records the stop in the guest.
	expect(Date.now() - before).toBeLessThan(2000);
	expect(existsSync(join(root, "release-install"))).toBe(false);
	expect(launched()).toBe("");

	writeFileSync(join(root, "release-install"), "");
	expect(await starting).toBe(false);
	expect(launched()).toBe("");
});

guestTest("stopping from another process between the install and the launch cancels the launch", async () => {
	const { browsers, exec, launched } = setup();
	writeFileSync(join(browsers, ".complete"), "");
	const { runtime: runtimeA, at, release } = gated(exec, "base64 -d");
	const runtimeB = { exec } as unknown as GajaeRuntime;
	const starting = startScreen(runtimeA, "red");
	await at;
	await stopScreen(runtimeB, "red");
	release();
	expect(await starting).toBe(false);
	expect(launched()).toBe("");
});

guestTest("stopping before the start reads the counter cancels the launch", async () => {
	const { browsers, exec, launched } = setup();
	writeFileSync(join(browsers, ".complete"), "");
	const { runtime, at, release } = gated(exec, "Prints the stop counter");
	const starting = startScreen(runtime, "red");
	await at;
	await stopScreen(runtime, "red");
	release();
	expect(await starting).toBe(false);
	expect(launched()).toBe("");
});

guestTest("a start cancelled by a failed stop reports that the screen did not start", async () => {
	const { root, exec, launched } = setup();
	const runtime = {
		exec: async (name: string, command: readonly string[], stdin?: string) => {
			if (command[2]?.includes("Ends the desktop")) return { exitCode: 1, stdout: "", stderr: "guest refused" };
			return exec(name, command, stdin);
		},
	} as unknown as GajaeRuntime;
	const starting = startScreen(runtime, "red");
	await waitFor(() => existsSync(join(root, "install-started")));
	await expect(stopScreen(runtime, "red")).rejects.toThrow("stopping the screen failed: guest refused");
	writeFileSync(join(root, "release-install"), "");
	expect(await starting).toBe(false);
	expect(launched()).toBe("");
});

guestTest("the start script refuses to launch when the stop counter changed", async () => {
	const { home, browsers, runtime, launched } = setup();
	writeFileSync(join(browsers, ".complete"), "");
	writeFileSync(join(home, ".gajaeway-screen.stops"), "1\n");
	const stale = await runStartScript(runtime, "0");
	expect(stale.exitCode).toBe(0);
	expect(launched()).toBe("");

	const current = await runStartScript(runtime, "1");
	expect(current.exitCode).toBe(0);
	expect(launched()).toContain("Xvnc");
});

guestTest("a stop of an older fleet process cancels a pending start, but not a later one", async () => {
	const { home, browsers, exec, runtime, launched } = setup();
	writeFileSync(join(browsers, ".complete"), "");
	// The older stop.sh writes this marker and does not advance the counter.
	const olderStop = () => writeFileSync(join(home, ".gajaeway-screen.off"), "");
	olderStop();
	const { runtime: pending, at, release } = gated(exec, "apt-get update");
	const starting = startScreen(pending, "red");
	await at;
	olderStop();
	release();
	expect(await starting).toBe(false);
	expect(launched()).toBe("");

	expect(await startScreen(runtime, "red")).toBe(true);
	expect(launched()).toContain("Xvnc");
});

guestTest("a missing or unreadable stop counter is treated as zero", async () => {
	const { root, home, browsers, runtime, launched } = setup();
	writeFileSync(join(browsers, ".complete"), "");
	const counter = join(home, ".gajaeway-screen.stops");

	const missing = await runStartScript(runtime, "0");
	expect(missing.exitCode).toBe(0);
	expect(launched()).toContain("Xvnc");

	// A dangling symlink cannot be read even by root, unlike a mode-000 file.
	symlinkSync(join(root, "missing-counter"), counter);
	await stopScreen(runtime, "red");
	expect(readFileSync(counter, "utf8").trim()).toBe("1");

	writeFileSync(join(root, "launch.log"), "");
	writeFileSync(counter, "not a number\n");
	expect(await startScreen(runtime, "red")).toBe(true);
	expect(launched()).toContain("Xvnc");
});

guestTest("the screen starts again after it was switched off", async () => {
	const { browsers, runtime, launched, stopped } = setup();
	writeFileSync(join(browsers, ".complete"), "");

	await stopScreen(runtime, "red");
	expect(stopped()).toContain("Xvnc|Xtigervnc");

	expect(await startScreen(runtime, "red")).toBe(true);
	expect(launched()).toContain("Xvnc");
});

guestTest("a stop also leaves the marker that a pending start of an older fleet process checks", async () => {
	const { home, browsers, runtime } = setup();
	writeFileSync(join(browsers, ".complete"), "");
	const marker = join(home, ".gajaeway-screen.off");
	await stopScreen(runtime, "red");
	expect(existsSync(marker)).toBe(true);
	expect(await startScreen(runtime, "red")).toBe(true);
	expect(existsSync(marker)).toBe(false);
});

guestTest("two opens at once from separate processes start one display", async () => {
	const { browsers, exec, launched } = setup();
	writeFileSync(join(browsers, ".complete"), "");
	const runtimeA = { exec } as unknown as GajaeRuntime;
	const runtimeB = { exec } as unknown as GajaeRuntime;
	expect(await Promise.all([startScreen(runtimeA, "red"), startScreen(runtimeB, "red")])).toEqual([true, true]);
	expect(launched().match(/^Xvnc /gm)).toHaveLength(1);
});

test("the viewer stays when turning the screen off fails and can try again", async () => {
	let failStop = true;
	let connected = false;
	let connects = 0;
	let disconnects = 0;
	let backs = 0;
	const said: string[] = [];
	const viewer = startViewer({
		call: async (action: string) => {
			if (action === "screen") return { started: true };
			if (action === "screen-stop" && failStop) throw new Error("guest refused");
		},
		connect: () => {
			connects += 1;
			connected = true;
		},
		connected: () => connected,
		disconnect: () => {
			disconnects += 1;
			connected = false;
		},
		back: () => {
			backs += 1;
		},
		say: (message: string) => said.push(message),
	});
	await viewer.pending;
	expect(connects).toBe(1);

	await viewer.stop();
	expect(backs).toBe(0);
	expect(disconnects).toBe(0);
	expect(connected).toBe(true);
	expect(said.at(-1)).toBe("화면을 끄지 못했어요. guest refused");

	failStop = false;
	await viewer.stop();
	expect(disconnects).toBe(1);
	expect(backs).toBe(1);
});

test("a pending start that finishes after a failed stop connects", async () => {
	let resolveStart!: () => void;
	const startGate = new Promise<void>((resolve) => {
		resolveStart = resolve;
	});
	let connected = false;
	let connects = 0;
	let backs = 0;
	const said: string[] = [];
	const viewer = startViewer({
		call: async (action: string) => {
			if (action === "screen") {
				await startGate;
				return { started: true };
			}
			if (action === "screen-stop") throw new Error("guest refused");
		},
		connect: () => {
			connects += 1;
			connected = true;
		},
		connected: () => connected,
		disconnect: () => {
			connected = false;
		},
		back: () => {
			backs += 1;
		},
		say: (message: string) => said.push(message),
	});
	await viewer.stop();
	expect(backs).toBe(0);
	expect(connects).toBe(0);
	expect(said.at(-1)).toBe("화면을 끄지 못했어요. guest refused");

	resolveStart();
	await viewer.pending;
	expect(connects).toBe(1);
});

test("a start that finishes while a failed stop is pending connects when the stop fails", async () => {
	let resolveStart!: () => void;
	const startGate = new Promise<void>((resolve) => {
		resolveStart = resolve;
	});
	let rejectStop!: (error: Error) => void;
	const stopGate = new Promise<void>((_resolve, reject) => {
		rejectStop = reject;
	});
	let connected = false;
	let connects = 0;
	let backs = 0;
	const said: string[] = [];
	const viewer = startViewer({
		call: async (action: string) => {
			if (action === "screen") {
				await startGate;
				return { started: true };
			}
			if (action === "screen-stop") await stopGate;
		},
		connect: () => {
			connects += 1;
			connected = true;
		},
		connected: () => connected,
		disconnect: () => {
			connected = false;
		},
		back: () => {
			backs += 1;
		},
		say: (message: string) => said.push(message),
	});
	const stopping = viewer.stop();
	resolveStart();
	await viewer.pending;
	expect(connects).toBe(0);

	rejectStop(new Error("guest refused"));
	await stopping;
	expect(backs).toBe(0);
	expect(connects).toBe(1);
	expect(said.at(-1)).toBe("화면을 끄지 못했어요. guest refused");
});

test("a start cancelled by a failed stop does not connect the viewer", async () => {
	let resolveStart!: () => void;
	const startGate = new Promise<void>((resolve) => {
		resolveStart = resolve;
	});
	let failStop = true;
	let connected = false;
	let connects = 0;
	let disconnects = 0;
	let backs = 0;
	const said: string[] = [];
	const viewer = startViewer({
		call: async (action: string) => {
			if (action === "screen") {
				await startGate;
				return { started: false };
			}
			if (action === "screen-stop" && failStop) throw new Error("guest refused");
		},
		connect: () => {
			connects += 1;
			connected = true;
		},
		connected: () => connected,
		disconnect: () => {
			disconnects += 1;
			connected = false;
		},
		back: () => {
			backs += 1;
		},
		say: (message: string) => said.push(message),
	});
	await viewer.stop();
	expect(backs).toBe(0);
	expect(disconnects).toBe(0);
	expect(said.at(-1)).toBe("화면을 끄지 못했어요. guest refused");

	resolveStart();
	await viewer.pending;
	expect(said.at(-1)).toBe("화면을 끄지 못했어요. guest refused");
	expect(connects).toBe(0);
	expect(connected).toBe(false);

	await viewer.stop();
	expect(connects).toBe(0);
	expect(backs).toBe(0);
	failStop = false;
	await viewer.stop();
	expect(disconnects).toBe(1);
	expect(backs).toBe(1);
});

test("a start cancelled without a viewer stop reports the screen is off", async () => {
	let connected = false;
	let connects = 0;
	let backs = 0;
	const said: string[] = [];
	const viewer = startViewer({
		call: async (action: string) => {
			if (action === "screen") return { started: false };
		},
		connect: () => {
			connects += 1;
			connected = true;
		},
		connected: () => connected,
		disconnect: () => {
			connected = false;
		},
		back: () => {
			backs += 1;
		},
		say: (message: string) => said.push(message),
	});
	await viewer.pending;
	expect(connects).toBe(0);
	expect(backs).toBe(0);
	expect(said).toEqual(["화면이 꺼졌어요."]);
});

test("the viewer keeps the page on a failed stop and connects a late start", async () => {
	type Element = { textContent: string; onclick?: () => Promise<void> | void };
	const elements = new Map<string, Element>();
	for (const id of ["name", "status", "back", "paste", "off", "screen"]) elements.set(id, { textContent: "" });
	const replaced: string[] = [];
	const rfbs: { disconnected: boolean }[] = [];
	class FakeRfb {
		disconnected = false;
		background = "";
		scaleViewport = false;
		resizeSession = false;
		constructor(_element: unknown, _url: string) {
			rfbs.push(this);
		}
		addEventListener(_type: string, _listener: () => void) {}
		focus() {}
		sendKey(_key: number, _code: string, _down: boolean) {}
		clipboardPasteFrom(_text: string) {}
		disconnect() {
			this.disconnected = true;
		}
	}
	const globals = globalThis as unknown as Record<string, unknown>;
	const saved = { location: globals.location, document: globals.document, fetch: globals.fetch };
	const document = { getElementById: (id: string) => elements.get(id) ?? null };
	const location = { hash: "#tok/place/name", host: "127.0.0.1", replace: (url: string) => replaced.push(url) };
	let resolveStart!: (value: unknown) => void;
	const startGate = new Promise((resolve) => {
		resolveStart = resolve;
	});
	let screenRequested = false;
	let stopFails = true;
	const fetch = async (input: unknown) => {
		const url = String(input);
		if (url.endsWith("/screen")) {
			screenRequested = true;
			await startGate;
			return { ok: true, json: async () => ({ started: true }) };
		}
		if (url.endsWith("/screen-stop")) {
			if (stopFails) return { ok: false, json: async () => ({ error: "guest refused" }) };
			return { ok: true, json: async () => ({}) };
		}
		throw new Error(`unexpected request ${url}`);
	};
	globals.location = location;
	globals.document = document;
	globals.fetch = fetch;
	mock.module("@novnc/novnc", () => ({ default: FakeRfb }));
	cleanups.push(() => {
		globals.location = saved.location;
		globals.document = saved.document;
		globals.fetch = saved.fetch;
		mock.restore();
	});

	const viewerUrl: string = "../src/screen/viewer.js?failed-stop";
	await import(viewerUrl);
	await waitFor(() => screenRequested);
	expect(elements.get("status")?.textContent).toBe("화면을 준비하는 중… 처음에는 몇 분 걸려요.");

	await elements.get("off")?.onclick?.();
	expect(replaced).toEqual([]);
	expect(elements.get("status")?.textContent).toBe("화면을 끄지 못했어요. guest refused");
	expect(rfbs).toHaveLength(0);

	resolveStart(undefined);
	await waitFor(() => rfbs.length === 1);

	await elements.get("off")?.onclick?.();
	expect(replaced).toEqual([]);
	expect(rfbs[0]?.disconnected).toBe(false);
	expect(elements.get("status")?.textContent).toBe("화면을 끄지 못했어요. guest refused");

	stopFails = false;
	await elements.get("off")?.onclick?.();
	expect(rfbs[0]?.disconnected).toBe(true);
	expect(replaced).toEqual(["/#tok"]);
});
