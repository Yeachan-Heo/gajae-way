#!/usr/bin/env bun
/**
 * Installs the GJC version the gateway pins and runs the live relay-turn test
 * against it, with a loopback server standing in for the Anthropic API. The
 * test fails unless the turn's `bash` call succeeds.
 *
 * The login is an OAuth-format placeholder because GJC renames tools on the
 * wire for OAuth logins only. No account, secret or model cost is involved.
 */
import { mkdir, mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { delimiter, dirname, join } from "node:path";
import { installPinnedGjc } from "../packages/cli/src/gjc-install";
import gateway from "../packages/gateway/package.json";

const RELAY_TEST = join(import.meta.dir, "../packages/gateway/test/relay-turn-live.e2e.test.ts");

interface MessagesRequest {
	model: string;
	tools?: { name: string }[];
	messages: { content: string | { type: string }[] }[];
}

type Block = { type: "text"; text: string } | { type: "tool_use"; name: string; input: object };

function streamReply(model: string, blocks: Block[]): Response {
	const events = [
		{
			type: "message_start",
			message: {
				id: `msg_${crypto.randomUUID()}`,
				type: "message",
				role: "assistant",
				model,
				content: [],
				stop_reason: null,
				usage: { input_tokens: 1, output_tokens: 0 },
			},
		},
		...blocks.flatMap((block, index) => [
			block.type === "text"
				? { type: "content_block_start", index, content_block: { type: "text", text: "" } }
				: {
						type: "content_block_start",
						index,
						content_block: { type: "tool_use", id: `toolu_${crypto.randomUUID()}`, name: block.name, input: {} },
					},
			{
				type: "content_block_delta",
				index,
				delta:
					block.type === "text"
						? { type: "text_delta", text: block.text }
						: { type: "input_json_delta", partial_json: JSON.stringify(block.input) },
			},
			{ type: "content_block_stop", index },
		]),
		{
			type: "message_delta",
			delta: { stop_reason: blocks.some((block) => block.type === "tool_use") ? "tool_use" : "end_turn" },
			usage: { output_tokens: 1 },
		},
		{ type: "message_stop" },
	];
	return new Response(events.map((event) => `event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`).join(""), {
		headers: { "content-type": "text/event-stream" },
	});
}

/** Plays the model's side of the turn that RELAY_TEST prompts for. */
async function answer(request: Request): Promise<Response> {
	if (request.method !== "POST" || new URL(request.url).pathname !== "/v1/messages") {
		return new Response(null, { status: 404 });
	}
	const body = new Uint8Array(await request.arrayBuffer());
	const json = request.headers.get("content-encoding") === "gzip" ? Bun.gunzipSync(body) : body;
	const { model, tools = [], messages }: MessagesRequest = JSON.parse(new TextDecoder().decode(json));
	const last = messages.at(-1)?.content;
	if (Array.isArray(last) && last.some((block) => block.type === "tool_result")) {
		return streamReply(model, [{ type: "text", text: "RELAY_LIVE_FINAL." }]);
	}
	// Like the real API, call the tool by the name this request offered.
	const bash = tools.find(({ name }) => name === "bash" || name.endsWith("_bash"));
	if (!bash) return streamReply(model, [{ type: "text", text: "No bash tool was offered." }]);
	return streamReply(model, [
		{ type: "text", text: "RELAY_LIVE_INTERIM." },
		{ type: "tool_use", name: bash.name, input: { command: "ls" } },
	]);
}

const root = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-pinned-gjc-")));
try {
	const home = join(root, "home");
	const agentDir = join(root, "agent");
	await Promise.all([mkdir(home), mkdir(agentDir, { mode: 0o700 })]);
	const executable = await installPinnedGjc({ home: join(root, "gajaeway"), version: gateway.gjc.version });
	console.log(`Running a relay turn on the pinned gjc ${gateway.gjc.version}`);
	using server = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch: answer });
	const child = Bun.spawn([process.execPath, "test", RELAY_TEST], {
		cwd: root,
		// Not inherited: an ambient login or GJC_* setting could bypass the loopback server.
		env: {
			PATH: [dirname(process.execPath), process.env.PATH].join(delimiter),
			HOME: home,
			TMPDIR: root,
			GAJAEWAY_E2E_GJC: "1",
			GJC_EXECUTABLE: executable,
			GJC_CODING_AGENT_DIR: agentDir,
			ANTHROPIC_BASE_URL: server.url.origin,
			ANTHROPIC_OAUTH_TOKEN: "sk-ant-oat01-fixture",
		},
		stdin: "ignore",
		stdout: "inherit",
		stderr: "inherit",
	});
	process.exitCode = await child.exited;
} finally {
	await rm(root, { recursive: true, force: true });
}
