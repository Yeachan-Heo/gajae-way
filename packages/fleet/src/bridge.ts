import { spawn } from "node:child_process";
import { once } from "node:events";
import { rm } from "node:fs/promises";
import { createServer, type Server } from "node:net";
import { join } from "node:path";
import { GUEST_PATH } from "./login";
import { readJson, writeJson } from "./private-file";
import type { GajaeRuntime } from "./runtime";

/** A runtime whose machines can reach a socket on this computer. */
export interface ForwardingRuntime extends GajaeRuntime {
	/** The host command that keeps `guestSocket` connected to `hostSocket` while it runs. */
	forwardCommand(name: string, guestSocket: string, hostSocket: string): readonly string[];
}

const GUEST_SOCKET = "/tmp/gajae-aside.sock";

/**
 * The `aside` command inside a gajae. It offers `repl` and `exec` with the real
 * CLI's spelling, and can do no more than the MCP tools of the same name: it
 * never runs a command line on this computer.
 */
const GUEST_COMMAND = `#!/usr/bin/env bun
const USAGE = "usage: aside repl '<JavaScript>' | aside exec '<prompt>'\\nRuns in the Aside browser on the user's own computer.";
const [tool, ...words] = process.argv.slice(2);
const text = words.join(" ").trim();
if (!["repl", "exec"].includes(tool) || !text) { console.error(USAGE); process.exit(2); }
const fail = (message) => { console.error("aside: " + message); process.exit(1); };
let buffer = "";
const decoder = new TextDecoder();
const frame = (message) => JSON.stringify({ jsonrpc: "2.0", ...message }) + "\\n";
await Bun.connect({ unix: "${GUEST_SOCKET}", socket: {
	open(socket) {
		socket.write(frame({ id: 1, method: "initialize", params: { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "gajae", version: "1" } } })
			+ frame({ method: "notifications/initialized" })
			+ frame({ id: 2, method: "tools/call", params: { name: tool, arguments: tool === "repl" ? { title: "gajae", code: text } : { prompt: text } } }));
	},
	data(_socket, chunk) {
		buffer += decoder.decode(chunk, { stream: true });
		const lines = buffer.split("\\n");
		buffer = lines.pop();
		for (const line of lines) {
			if (!line.startsWith("{")) continue;
			const message = JSON.parse(line);
			if (message.id === undefined || message.method) continue;
			if (message.error) fail(message.error.message);
			if (message.id !== 2) continue;
			for (const part of message.result.content ?? []) console.log(part.type === "text" ? part.text : "[" + part.type + "]");
			process.exit(message.result.isError ? 1 : 0);
		}
	},
	close() { fail("the user's Aside browser is not connected. It needs the gajae app and Aside open on their computer."); },
	error(_socket, error) { fail(error.message); },
} }).catch(() => fail("the user's Aside browser is not connected. It needs the gajae app and Aside open on their computer."));
`;

/**
 * Makes the bridge known to every engine. Claude, Codex and agy get it as an MCP
 * server. gjc loads no MCP servers in gateway sessions, but has a browser mode
 * that drives the \`aside\` command.
 */
const REGISTER = `set -eu
${GUEST_PATH}
rm -f ${GUEST_SOCKET}
mkdir -p "$HOME/.local/bin"
cat > "$HOME/.local/bin/aside.tmp"
chmod 755 "$HOME/.local/bin/aside.tmp"
mv "$HOME/.local/bin/aside.tmp" "$HOME/.local/bin/aside"
bridge="UNIX-CONNECT:${GUEST_SOCKET}"
claude mcp get aside > /dev/null 2>&1 || claude mcp add --scope user aside -- socat - "$bridge"
codex mcp get aside > /dev/null 2>&1 || codex mcp add aside -- socat - "$bridge"
agy mcp add aside socat - "$bridge"
gjc="$HOME/.gajaeway/gjc/current/bin/gjc"
if [ -x "$gjc" ]; then
	GJC_CODING_AGENT_DIR="$HOME/.gajaeway/broker/agent" "$gjc" config set browser.backend aside
fi`;

/**
 * Lets gajaes in local VMs drive the Aside browser the user already has open.
 * Each connection gets its own `aside mcp` process on this computer. The VM only
 * ever sees that protocol: no cookie, profile or login is copied into it.
 */
export class AsideBridge {
	/** The ssh process that carries each gajae's socket. */
	readonly #tunnels = new Map<string, Bun.Subprocess>();
	readonly #hostSocket: string;
	readonly #settingsPath: string;
	#listener: Server | undefined;
	#reconciling: Promise<void> | undefined;

	constructor(
		readonly runtime: ForwardingRuntime,
		readonly aside: string,
		directory: string,
	) {
		this.#hostSocket = join(directory, "aside.sock");
		this.#settingsPath = join(directory, "bridge.json");
	}

	async enabled(): Promise<boolean> {
		const settings = (await readJson(this.#settingsPath)) as { aside?: unknown } | undefined;
		return settings?.aside !== false;
	}

	async setEnabled(aside: boolean): Promise<void> {
		await writeJson(this.#settingsPath, { aside });
		// A pass that began under the old setting could otherwise reconnect afterwards.
		await this.#reconciling?.catch(() => undefined);
		if (aside) await this.reconcile();
		else await this.stop();
	}

	connected(name: string): boolean {
		return this.#tunnels.get(name)?.exitCode === null;
	}

	/** Registers again, for a gajae whose engine was only just installed. If it fails, the next pass retries. */
	async reconnect(name: string): Promise<void> {
		// A pass that began before the change would otherwise count as the new registration.
		await this.#reconciling?.catch(() => undefined);
		const tunnel = this.#tunnels.get(name);
		this.#tunnels.delete(name);
		tunnel?.kill();
		await tunnel?.exited;
		await this.reconcile();
	}

	/** Connects running gajaes that are not connected yet and drops the ones that went away. */
	reconcile(): Promise<void> {
		this.#reconciling ??= this.#reconcile().finally(() => {
			this.#reconciling = undefined;
		});
		return this.#reconciling;
	}

	async stop(): Promise<void> {
		for (const tunnel of this.#tunnels.values()) tunnel.kill();
		this.#tunnels.clear();
		this.#listener?.close();
		this.#listener = undefined;
		await rm(this.#hostSocket, { force: true });
	}

	async #reconcile(): Promise<void> {
		if (!(await this.enabled())) return;
		const running = new Set((await this.runtime.list()).filter((g) => g.state === "running").map((g) => g.name));
		for (const [name, tunnel] of this.#tunnels) {
			if (running.has(name) && tunnel.exitCode === null) continue;
			tunnel.kill();
			this.#tunnels.delete(name);
		}
		await this.#listen();
		for (const name of running) {
			if (this.#tunnels.has(name)) continue;
			// One gajae that is still booting must not keep the others from connecting.
			await this.#connect(name).catch((error: Error) => console.error(`aside bridge ${name}: ${error.message}`));
		}
	}

	async #connect(name: string): Promise<void> {
		const prepared = await this.runtime.exec(name, ["sh", "-c", REGISTER], GUEST_COMMAND);
		if (prepared.exitCode !== 0) throw new Error(prepared.stderr.trim().slice(-500) || "registration failed");
		const tunnel = Bun.spawn([...this.runtime.forwardCommand(name, GUEST_SOCKET, this.#hostSocket)], {
			stdin: "ignore",
			stdout: "ignore",
			stderr: "ignore",
		});
		this.#tunnels.set(name, tunnel);
	}

	async #listen(): Promise<void> {
		if (this.#listener) return;
		await rm(this.#hostSocket, { force: true });
		const listener = createServer((socket) => {
			const child = spawn(this.aside, ["mcp"], { stdio: ["pipe", "pipe", "ignore"] });
			// Either side can vanish first; closing the other is all the handling that needs.
			const end = () => {
				socket.destroy();
				child.kill();
			};
			for (const stream of [socket, child, child.stdin, child.stdout]) stream.on("error", end);
			socket.on("close", end);
			socket.pipe(child.stdin);
			child.stdout.pipe(socket);
		});
		listener.listen(this.#hostSocket);
		await once(listener, "listening");
		this.#listener = listener;
	}
}
