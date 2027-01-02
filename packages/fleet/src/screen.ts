import type { ServerWebSocket } from "bun";
import { GUEST_PATH } from "./login";
import type { GajaeRuntime } from "./runtime";
import installScript from "./screen/install.sh" with { type: "text" };
import recordScript from "./screen/record.sh" with { type: "text" };
import startScript from "./screen/start.sh" with { type: "text" };
import stopScript from "./screen/stop.sh" with { type: "text" };
import wallpaper from "./screen/wallpaper.png" with { type: "file" };

/** Ties a start to the stop counter it saw before installing; a later stop cancels its launch. */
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

/** Installs the gajae's desktop when it is missing and starts it. The first time takes minutes. */
export async function startScreen(runtime: GajaeRuntime, name: string): Promise<void> {
	const stops = await recordStops(runtime, name);
	const steps = [
		{ step: "installing the screen", script: installScript, stdin: "" },
		{
			step: "starting the screen",
			script: 'base64 -d | sh -c "$1" sh "$2"',
			stdin: Buffer.from(await Bun.file(wallpaper).arrayBuffer()).toString("base64"),
		},
	];
	for (const { step, script, stdin } of steps) {
		const result = await runtime.exec(name, ["sh", "-c", `${GUEST_PATH}${script}`, "sh", startScript, stops], stdin);
		if (result.exitCode !== 0)
			throw new Error(`${step} failed: ${result.stderr.trim().slice(-1000) || `exit ${result.exitCode}`}`);
	}
}

/** Ends the desktop and its browser. Logins stay in the browser's profile. */
export async function stopScreen(runtime: GajaeRuntime, name: string): Promise<void> {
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
