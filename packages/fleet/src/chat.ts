import { GajaewayClient, LOOPBACK_ORIGIN } from "@gajae-gateway/sdk";
import type { GajaeRuntime } from "./runtime";

/** Bridges stdio to the gateway socket, which is reachable only from inside the gajae. */
const BRIDGE = 'exec socat - "UNIX-CONNECT:$HOME/.gajaeway/gateway.sock"';

export interface ChatConnection {
	/** Sends one message and resolves with the complete reply. */
	send(text: string): Promise<string>;
	close(): Promise<void>;
}

export async function openChat(runtime: GajaeRuntime, name: string): Promise<ChatConnection> {
	const child = Bun.spawn([...runtime.hostCommand(name, ["sh", "-c", BRIDGE])], {
		stdin: "pipe",
		stdout: "pipe",
		stderr: "ignore",
	});
	const writable = {
		write(data: Uint8Array | string) {
			child.stdin.write(data);
			return child.stdin.flush();
		},
	};
	try {
		const client = await GajaewayClient.connectStdio(
			{ readable: child.stdout, writable },
			{ clientName: "gajae-fleet" },
		);
		const waiting = new Map<string, { resolve(text: string): void; reject(error: Error): void }>();
		// A reply can arrive before the send that caused it has returned its turn id.
		const early = new Map<string, string>();
		client.onChatMessage((message) => {
			if (message.origin.platform !== "loopback" || !message.final) return;
			const waiter = waiting.get(message.turnId);
			if (waiter) waiter.resolve(message.text);
			else early.set(message.turnId, message.text);
		});
		void child.exited.then(() => {
			for (const waiter of waiting.values()) waiter.reject(new Error(`the connection to ${name} was lost`));
		});
		return {
			async send(text) {
				early.clear();
				const { turnId } = await client.chatSend(LOOPBACK_ORIGIN, text);
				if (turnId === null) throw new Error(`${name} did not take the message`);
				const reply = early.get(turnId);
				if (reply !== undefined) return reply;
				try {
					return await new Promise<string>((resolve, reject) => waiting.set(turnId, { resolve, reject }));
				} finally {
					waiting.delete(turnId);
				}
			},
			async close() {
				await client.close();
				child.kill();
			},
		};
	} catch (error) {
		child.kill();
		throw error;
	}
}
