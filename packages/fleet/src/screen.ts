import type { ServerWebSocket } from "bun";
import { GUEST_PATH } from "./login";
import type { GajaeRuntime } from "./runtime";
import installScript from "./screen/install.sh" with { type: "text" };
import recordScript from "./screen/record.sh" with { type: "text" };
import startScript from "./screen/start.sh" with { type: "text" };
import stopScript from "./screen/stop.sh" with { type: "text" };
import wallpaper from "./screen/wallpaper.png" with { type: "file" };

interface ScreenStart {
	cancelled: boolean;
}

const STARTED = "gajae-screen:started";
const CANCELLED = "gajae-screen:cancelled";

/**
 * Starts in flight in this process, keyed by runtime and gajae. A stop on the same runtime
 * synchronously cancels every start registered before it, including one that has not yet read
 * the guest stop counter. Starts in another process are not in this map: the guest counter
 * still orders a stop from another process that lands after that start took its snapshot, but
 * a start in another process delayed before its snapshot can launch after that stop.
 */
const starting = new WeakMap<GajaeRuntime, Map<string, Set<ScreenStart>>>();

function startsOf(runtime: GajaeRuntime): Map<string, Set<ScreenStart>> {
	let starts = starting.get(runtime);
	if (!starts) {
		starts = new Map();
		starting.set(runtime, starts);
	}
	return starts;
}

/** Reads the guest stop counter; start.sh launches only while it still matches. A later stop advances it. */
async function recordStops(runtime: GajaeRuntime, name: string): Promise<string> {
	const result = await runtime.exec(name, ["sh", "-c", `${GUEST_PATH}${recordScript}`]);
	if (result.exitCode !== 0)
		throw new Error(
			`reading the screen stop count failed: ${result.stderr.trim().slice(-1000) || `exit ${result.exitCode}`}`,
		);
	const stops = result.stdout.trim();
	if (!/^\d+$/.test(stops))
		throw new Error(`reading the screen stop count failed: unexpected output ${stops.slice(0, 200) || "(empty)"}`);
	return stops;
}

/**
 * Installs the gajae's desktop when it is missing and starts it. The first time takes minutes.
 * Resolves false when a stop superseded this start before it launched the screen.
 */
export async function startScreen(runtime: GajaeRuntime, name: string): Promise<boolean> {
	// Registered before the first await, so a stop on this runtime cancels a delayed start.
	const run: ScreenStart = { cancelled: false };
	const starts = startsOf(runtime);
	let active = starts.get(name);
	if (!active) {
		active = new Set();
		starts.set(name, active);
	}
	active.add(run);
	try {
		const stops = await recordStops(runtime, name);
		if (run.cancelled) return false;
		const steps = [
			{ step: "installing the screen", script: installScript, stdin: "", launch: false },
			{
				step: "starting the screen",
				script: 'base64 -d | sh -c "$1" sh "$2"',
				stdin: Buffer.from(await Bun.file(wallpaper).arrayBuffer()).toString("base64"),
				launch: true,
			},
		];
		for (const { step, script, stdin, launch } of steps) {
			if (run.cancelled) return false;
			const result = await runtime.exec(name, ["sh", "-c", `${GUEST_PATH}${script}`, "sh", startScript, stops], stdin);
			if (result.exitCode !== 0)
				throw new Error(`${step} failed: ${result.stderr.trim().slice(-1000) || `exit ${result.exitCode}`}`);
			if (!launch) continue;
			const outcome = result.stdout.trim().split("\n").at(-1)?.trim();
			if (outcome === CANCELLED) return false;
			if (outcome === STARTED) return true;
			throw new Error(`${step} failed: unexpected output ${outcome?.slice(0, 200) || "(empty)"}`);
		}
		return false;
	} finally {
		active.delete(run);
		if (active.size === 0) starts.delete(name);
	}
}

/** Ends the desktop and its browser. Logins stay in the browser's profile. */
export async function stopScreen(runtime: GajaeRuntime, name: string): Promise<void> {
	// Cancels starts already registered on this runtime; the guest counter still covers stops
	// from another fleet process once a start has taken its snapshot.
	const active = startsOf(runtime).get(name);
	for (const run of active ?? []) run.cancelled = true;
	const result = await runtime.exec(name, ["sh", "-c", `${GUEST_PATH}${stopScript}`]);
	if (result.exitCode !== 0)
		throw new Error(`stopping the screen failed: ${result.stderr.trim().slice(-1000) || `exit ${result.exitCode}`}`);
}

export interface ScreenSocket {
	readonly command: readonly string[];
	child?: Bun.Subprocess<"pipe", "pipe", "ignore">;
}

/** The host command that carries the display; the same path chat uses, so it works wherever a gajae lives. */
export async function screenCommand(runtime: GajaeRuntime, name: string): Promise<readonly string[]> {
	await runtime.verify(name);
	return runtime.hostCommand(name, ["sh", "-c", 'exec socat - "UNIX-CONNECT:$HOME/.gajaeway-screen/screen.sock"']);
}

export const screenHandlers = {
	open(socket: ServerWebSocket<ScreenSocket>) {
		const child = Bun.spawn([...socket.data.command], { stdin: "pipe", stdout: "pipe", stderr: "ignore" });
		socket.data.child = child;
		void (async () => {
			for await (const chunk of child.stdout) socket.sendBinary(chunk);
			socket.close();
		})();
	},
	message(socket: ServerWebSocket<ScreenSocket>, data: string | Buffer) {
		socket.data.child?.stdin.write(data);
		void socket.data.child?.stdin.flush();
	},
	close(socket: ServerWebSocket<ScreenSocket>) {
		socket.data.child?.kill();
	},
};
