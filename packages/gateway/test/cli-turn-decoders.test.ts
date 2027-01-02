import { describe, expect, test } from "bun:test";
import { ClaudeTurnDecoder, claudeTurnAdapter } from "../src/orchestrator/claude-engine";
import { type CliTurnDecoder, CliTurnFrameTranslator } from "../src/orchestrator/cli-stream";
import { CodexTurnDecoder, codexTurnAdapter, parseCodexModels } from "../src/orchestrator/codex-engine";

const correlation = { opRef: "gw-1", commandId: "c1", turnId: "t1" };
const decode = (decoder: CliTurnDecoder, records: readonly object[]) =>
	records.flatMap((record) => decoder.push(JSON.stringify(record)));

function frames(engine: "claude" | "codex", decoder: CliTurnDecoder, records: readonly object[]) {
	const translator = new CliTurnFrameTranslator(correlation, engine);
	return decode(decoder, records).flatMap((event) => translator.push(event));
}

describe("claude stream", () => {
	const session_id = "s-1";
	const assistant = (content: object[], extra: object = {}) => ({
		type: "assistant",
		session_id,
		parent_tool_use_id: null,
		message: {
			role: "assistant",
			model: "claude-opus-5-5",
			content,
			usage: { input_tokens: 10, cache_read_input_tokens: 90, output_tokens: 5 },
		},
		...extra,
	});

	test("maps tools, replies and context usage, and keeps subagent text out of the reply", () => {
		const output = frames("claude", new ClaudeTurnDecoder(), [
			{ type: "system", subtype: "hook_started", session_id },
			{ type: "system", subtype: "init", session_id, model: "claude-opus-5-5", cwd: "/w", permissionMode: "auto" },
			assistant([{ type: "thinking", thinking: "hm" }]),
			assistant([{ type: "tool_use", id: "tu-1", name: "Bash", input: { command: "ls" } }]),
			assistant([{ type: "text", text: "SUBAGENT" }], { parent_tool_use_id: "tu-1" }),
			{
				type: "user",
				session_id,
				parent_tool_use_id: null,
				message: { role: "user", content: [{ type: "tool_result", tool_use_id: "tu-1", is_error: true }] },
			},
			assistant([{ type: "text", text: "DONE" }]),
			{
				type: "result",
				subtype: "success",
				is_error: false,
				session_id,
				result: "DONE",
				stop_reason: "end_turn",
				modelUsage: { "claude-haiku-4-5": { contextWindow: 10 }, "claude-opus-5-5": { contextWindow: 1000 } },
			},
		]);
		expect(output.filter((frame) => frame.kind !== "progress").map((frame) => frame.kind)).toEqual([
			"agent_start",
			"tool_execution_start",
			"tool_execution_end",
			"message_end",
			"agent_end",
		]);
		expect(output.flatMap((frame) => frame.assistantText ?? [])).toEqual(["DONE"]);
		expect(output.find((frame) => frame.kind === "tool_execution_start")?.payload).toMatchObject({
			toolName: "Bash",
			event: { args: { command: "ls" } },
		});
		expect(output.find((frame) => frame.kind === "tool_execution_end")?.payload).toMatchObject({
			event: { isError: true },
		});
		expect(output.at(-1)?.payload).toMatchObject({ usage: { totalTokens: 105, contextPercent: 11 } });
	});

	test("finds the context window of a model variant by its canonical name", () => {
		const events = decode(new ClaudeTurnDecoder(), [
			assistant([{ type: "text", text: "OK" }]),
			{
				type: "result",
				subtype: "success",
				is_error: false,
				session_id,
				result: "OK",
				modelUsage: { "claude-opus-5-5[1m]": { contextWindow: 500, canonicalModel: "claude-opus-5-5" } },
			},
		]);
		expect(events.at(-1)).toMatchObject({ usage: { totalTokens: 105, contextPercent: 21 } });
	});

	test("an API error is a failed turn, never a delivered reply", () => {
		const message = "Failed to authenticate: OAuth session expired and could not be refreshed";
		const output = frames("claude", new ClaudeTurnDecoder(), [
			assistant([{ type: "text", text: message }], { error: "authentication_failed", is_api_error_message: true }),
			{ type: "result", subtype: "success", is_error: true, session_id, result: message },
		]);
		expect(output.some((frame) => frame.assistantText !== undefined)).toBe(false);
		expect(output.at(-1)).toMatchObject({
			kind: "agent_failed",
			payload: { error: { code: "claude_authentication_failed", message } },
		});
	});

	test("background work can report another result after the first", () => {
		const result = { type: "result", subtype: "success", is_error: false, session_id, result: "A" };
		const events = decode(new ClaudeTurnDecoder(), [
			result,
			assistant([{ type: "text", text: "B" }]),
			{ ...result, result: "B" },
		]);
		expect(events.flatMap((event) => (event.event === "result" ? [event.response] : []))).toEqual(["A", "B"]);
	});

	test("builds resumable headless arguments without the prompt in them", () => {
		const adapter = claudeTurnAdapter({
			disallowedTools: ["Bash(git push *)", "WebFetch"],
			effort: "high",
		});
		expect(adapter.resolveModel("anthropic/claude-opus-5-5:minimal")).toEqual({
			model: "claude-opus-5-5",
			effort: "low",
		});
		expect(adapter.resolveModel({ preset: "opus" })).toEqual({ model: "opus", effort: "high" });
		const args = adapter.buildArgs({
			conversationId: "s-1",
			model: "opus",
			effort: "high",
			addDirs: ["/a", "/b"],
			imagePaths: [],
		});
		expect(args.join(" ")).toBe(
			"-p --input-format stream-json --output-format stream-json --verbose --dangerously-skip-permissions --permission-prompts none --setting-sources user --resume s-1 --model opus --effort high --disallowed-tools Bash(git push *) --disallowed-tools WebFetch --add-dir /a --add-dir /b",
		);
		expect(JSON.parse(adapter.encodePrompt("hi\nthere"))).toMatchObject({
			type: "user",
			message: { role: "user", content: "hi\nthere" },
		});
	});

	test("restricts setting sources to user on every launch shape, including resume and settingsFile", () => {
		const assertUserOnly = (args: readonly string[]): void => {
			const positions = args.flatMap((arg, index) => (arg === "--setting-sources" ? [index] : []));
			expect(positions).toHaveLength(1);
			expect(args[positions[0] + 1]).toBe("user");
			expect(args.join(" ")).not.toContain("user,project");
		};
		const configs = [
			{},
			{ settingsFile: "/home/operator/claude-settings.json" },
			{ settingsFile: "/home/operator/claude-settings.json", disallowedTools: ["WebFetch"], effort: "high" as const },
		];
		const launches = [
			{ addDirs: [], imagePaths: [] },
			{ addDirs: ["/gateway/memory"], imagePaths: [] },
			{ conversationId: "s-1", model: "opus", effort: "high", addDirs: ["/a"], imagePaths: [] },
		];
		for (const config of configs) {
			const adapter = claudeTurnAdapter(config);
			for (const launch of launches) {
				const args = adapter.buildArgs(launch);
				assertUserOnly(args);
				if (config.settingsFile) expect(args[args.indexOf("--settings") + 1]).toBe(config.settingsFile);
			}
		}
		// An unrecognized config field cannot widen the setting sources back to project/local.
		const tampered = {
			settingsFile: "/home/operator/claude-settings.json",
			settingSources: "user,project",
		} as Parameters<typeof claudeTurnAdapter>[0];
		const tamperedArgs = claudeTurnAdapter(tampered).buildArgs({ conversationId: "s-1", addDirs: [], imagePaths: [] });
		assertUserOnly(tamperedArgs);
		expect(tamperedArgs[tamperedArgs.indexOf("--settings") + 1]).toBe("/home/operator/claude-settings.json");
	});
});

describe("codex stream", () => {
	const item = (type: string, value: object) => ({ type, item: value });

	test("maps commands and replies, and treats error items as warnings", () => {
		const decoder = new CodexTurnDecoder();
		const command = { id: "item_2", type: "command_execution", command: "ls" };
		const output = frames("codex", decoder, [
			{ type: "thread.started", thread_id: "th-1" },
			item("item.completed", { id: "item_0", type: "error", message: "a warning" }),
			{ type: "turn.started" },
			item("item.completed", { id: "item_1", type: "agent_message", text: "Checking." }),
			item("item.started", { ...command, status: "in_progress" }),
			item("item.completed", { ...command, status: "failed", exit_code: 1 }),
			item("item.completed", { id: "item_3", type: "agent_message", text: "DONE" }),
			{ type: "turn.completed", usage: { input_tokens: 105718 } },
		]);
		expect(output.filter((frame) => frame.kind !== "progress").map((frame) => frame.kind)).toEqual([
			"agent_start",
			"message_end",
			"tool_execution_start",
			"tool_execution_end",
			"message_end",
			"agent_end",
		]);
		expect(output.flatMap((frame) => frame.assistantText ?? [])).toEqual(["Checking.", "DONE"]);
		expect(output.find((frame) => frame.kind === "tool_execution_end")?.payload).toMatchObject({
			event: { isError: true },
		});
		// Thread-cumulative usage must not be mistaken for the context size.
		expect(output.at(-1)?.payload).not.toHaveProperty("usage");
	});

	test("unwraps a provider refusal and survives reconnect errors before it", () => {
		const refusal = JSON.stringify({ error: { code: "model_not_found", message: "unknown provider for model x" } });
		const events = decode(new CodexTurnDecoder(), [
			{ type: "thread.started", thread_id: "th-1" },
			{ type: "error", message: "Reconnecting... 2/5" },
			{ type: "error", message: refusal },
			{ type: "turn.failed", error: { message: refusal } },
		]);
		expect(events.filter((event) => event.event === "result")).toEqual([
			{
				event: "result",
				conversationId: "th-1",
				status: "ERROR",
				response: "",
				error: "unknown provider for model x",
				finishedReason: "codex_model_not_found",
			},
		]);
	});

	test("places every option before resume and reads the prompt from stdin", () => {
		const launch = { model: "gpt-6-astra", effort: "high", addDirs: ["/a"], imagePaths: ["/i/1.png"] };
		const options =
			'exec --json --skip-git-repo-check --dangerously-bypass-approvals-and-sandbox --model gpt-6-astra --config model_reasoning_effort="high"';
		expect(codexTurnAdapter({}).buildArgs(launch).join(" ")).toBe(`${options} --image=/i/1.png -- -`);
		expect(
			codexTurnAdapter({})
				.buildArgs({ ...launch, conversationId: "th-1" })
				.join(" "),
		).toBe(`${options} resume --image=/i/1.png -- th-1 -`);
	});

	test("lists only the models Codex offers in its own picker", () => {
		const models = [
			{ slug: "gpt-6-astra", visibility: "list" },
			{ slug: "codex-auto-review", visibility: "hide" },
		];
		expect(parseCodexModels(JSON.stringify({ models }))).toEqual(["gpt-6-astra"]);
		expect(() => parseCodexModels("{}")).toThrow("no model catalog");
	});
});
