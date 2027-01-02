import { afterEach, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { GUEST_PATH } from "../src/login";
import type { GajaeRuntime } from "../src/runtime";
import { startScreen, stopScreen } from "../src/screen";
import startScript from "../src/screen/start.sh" with { type: "text" };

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
	executable(join(bin, "pgrep"), "#!/bin/sh\nexit 1\n");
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
setTimeout(() => process.exit(0), 1500);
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

guestTest("switching the screen off before the install reaches the guest cancels the launch", async () => {
	const { browsers, runtime, exec, launched } = setup();
	writeFileSync(join(browsers, ".complete"), "");
	let release!: () => void;
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	let calls = 0;
	const delayed = {
		exec: async (...args: Parameters<typeof exec>) => {
			if (calls++ === 0) await gate;
			return exec(...args);
		},
	} as unknown as GajaeRuntime;
	const starting = startScreen(delayed, "red");
	await waitFor(() => calls === 1);
	await stopScreen(delayed, "red");
	// The install now clears the stop marker, so only the cancelled request prevents the launch.
	release();
	await starting;
	expect(launched()).toBe("");

	await startScreen(runtime, "red");
	expect(launched()).toContain("Xvnc");
});

guestTest("switching the screen off while it installs cancels the launch", async () => {
	const { root, home, runtime, launched } = setup();
	const starting = startScreen(runtime, "red");
	await waitFor(() => existsSync(join(root, "install-started")));

	const before = Date.now();
	await stopScreen(runtime, "red");
	// Stopping does not wait for the long install, but records that the screen is off.
	expect(Date.now() - before).toBeLessThan(2000);
	expect(existsSync(join(root, "release-install"))).toBe(false);
	expect(existsSync(join(home, ".gajaeway-screen.off"))).toBe(true);
	expect(launched()).toBe("");

	writeFileSync(join(root, "release-install"), "");
	await starting;
	expect(launched()).toBe("");
});

guestTest("the start script refuses to launch after a stop marker was recorded", async () => {
	const { home, runtime, launched } = setup();
	writeFileSync(join(home, ".gajaeway-screen.off"), "");
	const result = await runtime.exec("red", ["sh", "-c", `${GUEST_PATH}${startScript}`, "sh", startScript], "");
	expect(result.exitCode).toBe(0);
	expect(launched()).toBe("");
});

guestTest("the screen starts again after it was switched off", async () => {
	const { home, browsers, runtime, launched, stopped } = setup();
	writeFileSync(join(browsers, ".complete"), "");
	writeFileSync(join(home, ".gajaeway-screen.off"), "");

	await startScreen(runtime, "red");
	expect(launched()).toContain("Xvnc");
	expect(existsSync(join(home, ".gajaeway-screen.off"))).toBe(false);

	await stopScreen(runtime, "red");
	expect(stopped()).toContain("Xvnc|Xtigervnc");
});
