import { expect, test } from "bun:test";
import { type ChatTurnClient, chatSession, openChat } from "../src/chat";
import type { GajaeRuntime } from "../src/runtime";

type Message = {
	readonly turnId: string;
	readonly origin: { readonly platform: string };
	readonly final: boolean;
	readonly text: string;
};
type Progress = {
	readonly turnId: string;
	readonly origin: { readonly platform: string };
	readonly final?: boolean;
};

function fixture() {
	let messages: ((message: Message) => void) | undefined;
	let progress: ((progress: Progress) => void) | undefined;
	let send: () => Promise<{ readonly turnId: string | null }> = async () => ({ turnId: "t1" });
	const client: ChatTurnClient = {
		chatSend: async () => await send(),
		onChatMessage(handler) {
			messages = handler;
			return () => {};
		},
		onChatProgress(handler) {
			progress = handler;
			return () => {};
		},
		close: async () => {},
	};
	return {
		client,
		onSend: (implementation: () => Promise<{ readonly turnId: string | null }>) => {
			send = implementation;
		},
		emitMessage: (turnId: string, text: string, platform = "loopback", final = true) =>
			messages?.({
				turnId,
				origin: { platform },
				final,
				text,
			}),
		emitProgress: (turnId: string, final = true, platform = "loopback") =>
			progress?.({
				turnId,
				origin: { platform },
				final,
			}),
	};
}

test("a final chat message settles the send", async () => {
	const { client, emitMessage } = fixture();
	const chat = chatSession(client, "red");
	const pending = chat.send("hello");
	await Bun.sleep(0);
	emitMessage("t1", "hi there");
	expect(await pending).toBe("hi there");
});

test("a silent turn settles on its final progress even before chatSend returns", async () => {
	const { client, emitProgress, onSend } = fixture();
	onSend(async () => {
		emitProgress("t1");
		return { turnId: "t1" };
	});
	const chat = chatSession(client, "red");
	expect(await chat.send("stay quiet")).toBe("");
});

test("a silent turn settles on a final progress that arrives after send returns", async () => {
	const { client, emitProgress } = fixture();
	const chat = chatSession(client, "red");
	const pending = chat.send("stay quiet");
	await Bun.sleep(0);
	emitProgress("t1");
	expect(await pending).toBe("");
});

test("a final message wins when progress lands after it", async () => {
	const { client, emitMessage, emitProgress, onSend } = fixture();
	onSend(async () => {
		emitMessage("t1", "the answer");
		emitProgress("t1");
		return { turnId: "t1" };
	});
	const chat = chatSession(client, "red");
	expect(await chat.send("hello")).toBe("the answer");
});

test("non-final events and other origins never settle a send", async () => {
	const { client, emitMessage, emitProgress } = fixture();
	const chat = chatSession(client, "red");
	const pending = chat.send("hello");
	await Bun.sleep(0);
	emitProgress("t1", false);
	emitProgress("t1", true, "slack");
	emitMessage("t1", "from slack", "slack");
	expect(await Promise.race([pending.then(() => "settled"), Bun.sleep(5).then(() => "waiting")])).toBe("waiting");
	emitProgress("t1");
	expect(await pending).toBe("");
});

test("openChat verifies ownership before spawning a streaming channel", async () => {
	const checked: string[] = [];
	const runtime = {
		verify: async (name: string) => {
			checked.push(name);
			throw new Error("not owned");
		},
		hostCommand: () => {
			throw new Error("must not spawn");
		},
	} as unknown as GajaeRuntime;
	await expect(openChat(runtime, "red")).rejects.toThrow("not owned");
	expect(checked).toEqual(["red"]);
});
