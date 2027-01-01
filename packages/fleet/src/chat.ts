import { GajaewayClient, LOOPBACK_ORIGIN } from "@gajae-gateway/sdk";
import type { GajaeRuntime } from "./runtime";

/** Bridges stdio to the gateway socket, which is reachable only from inside the gajae. */
const BRIDGE = 'exec socat - "UNIX-CONNECT:$HOME/.gajaeway/gateway.sock"';

export interface ChatConnection {
	/** Sends one message and resolves with the complete reply. */
	send(text: string): Promise<string>;
	close(): Promise<void>;
}

/** The subset of `GajaewayClient` settlement needs; tests drive it directly. */
export interface ChatTurnClient {
	chatSend(origin: typeof LOOPBACK_ORIGIN, text: string): Promise<{ readonly turnId: string | null }>;
	onChatMessage(
		handler: (message: {
			readonly turnId: string;
			readonly origin: { readonly platform: string };
			readonly final: boolean;
			readonly text: string;
		}) => void,
	): () => void;
	onChatProgress(
		handler: (progress: {
			readonly turnId: string;
			readonly origin: { readonly platform: string };
			readonly final?: boolean;
		}) => void,
	): () => void;
	close(): Promise<void>;
}

export function chatSession(
	client: ChatTurnClient,
	name: string,
	lost: Promise<unknown> = new Promise(() => {}),
): ChatConnection {
	const waiting = new Map<string, { resolve(text: string): void; reject(error: Error): void }>();
	// A completion can arrive before the send that caused it has returned its turn id.
	const early = new Map<string, string>();
	const settle = (turnId: string, text: string, fromMessage: boolean) => {
		const waiter = waiting.get(turnId);
		if (waiter) {
			waiting.delete(turnId);
			waiter.resolve(text);
			return;
		}
		if (fromMessage || !early.has(turnId)) early.set(turnId, text);
	};
	client.onChatMessage((message) => {
		if (message.origin.platform !== "loopback" || !message.final) return;
		settle(message.turnId, message.text, true);
	});
	// A turn that ends with a silence directive emits only a final progress event.
	client.onChatProgress((progress) => {
		if (progress.origin.platform !== "loopback" || progress.final !== true) return;
		settle(progress.turnId, "", false);
	});
	const lostWaiter = () => {
		for (const waiter of waiting.values()) waiter.reject(new Error(`the connection to ${name} was lost`));
		waiting.clear();
	};
	void lost.then(lostWaiter, lostWaiter);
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
		close: () => client.close(),
	};
}

export async function openChat(runtime: GajaeRuntime, name: string): Promise<ChatConnection> {
	await runtime.verify(name);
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
		const connection = chatSession(client, name, child.exited);
		return {
			send: connection.send,
			async close() {
				await connection.close();
				child.kill();
			},
		};
	} catch (error) {
		child.kill();
		throw error;
	}
}
