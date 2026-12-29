import { describe, expect, test } from "bun:test";
import {
	encodeAgyUserInputFrame,
	parseAgyModelsOutput,
	parseAgyStreamLine,
	resolveAgyModelAndEffort,
} from "../src/orchestrator/agy-stream";
import { CliTurnFrameTranslator } from "../src/orchestrator/cli-stream";

// Golden NDJSON frames captured directly from agy v1.6.1.
const GOLDEN_INIT =
	'{"event":"init","conversation_id":"48712c01-a201-45b1-88c7-d08303037280","init":{"model":"gemini-4-neon-low","cwd":"/workspace","tools":["run_command","view_file"],"permission_mode":"request-review"}}';
const GOLDEN_USER =
	'{"event":"step_update","step_update":{"conversation_id":"48712c01-a201-45b1-88c7-d08303037280","step_index":0,"state":"DONE","step_type":"user_input"}}';
const GOLDEN_TOOL_ACTIVE =
	'{"event":"step_update","step_update":{"conversation_id":"48712c01-a201-45b1-88c7-d08303037280","step_index":1,"state":"ACTIVE","step_type":"tool","tool_name":"run_command","tool_info":{"name":"run_command","parameters":{"CommandLine":"echo hi"}}}}';
const GOLDEN_TOOL_DONE =
	'{"event":"step_update","step_update":{"conversation_id":"48712c01-a201-45b1-88c7-d08303037280","step_index":1,"state":"DONE","step_type":"tool","tool_name":"run_command","duration_seconds":0.07,"tool_info":{"name":"run_command","parameters":{"CommandLine":"echo hi"},"output":"hi\\n"}}}';
const GOLDEN_DELTA_1 =
	'{"event":"step_update","step_update":{"conversation_id":"48712c01-a201-45b1-88c7-d08303037280","step_index":2,"state":"ACTIVE","step_type":"agent_response","text_delta":"Hello "}}';
const GOLDEN_DELTA_2 =
	'{"event":"step_update","step_update":{"conversation_id":"48712c01-a201-45b1-88c7-d08303037280","step_index":2,"state":"DONE","step_type":"agent_response","text_delta":"world!\\n","duration_seconds":1.2,"usage":{"input_tokens":1000,"output_tokens":12,"total_tokens":1012}}}';
const GOLDEN_RESULT_OK =
	'{"event":"result","result":{"conversation_id":"48712c01-a201-45b1-88c7-d08303037280","status":"SUCCESS","response":"Hello world!\\n","duration_seconds":1.3,"num_turns":1,"usage":{"input_tokens":1000,"output_tokens":12,"total_tokens":1012}}}';
const GOLDEN_RESULT_ERR =
	'{"event":"result","result":{"conversation_id":"fae02291-d1dd-4ee3-9b7a-e889273c8429","status":"ERROR","response":"","error":"stream input message is missing the \\"event\\" field","duration_seconds":0,"num_turns":0,"finished_reason":"error"}}';

describe("agy-stream", () => {
	test("encodeAgyUserInputFrame emits valid v1.6.1 user NDJSON", () => {
		const encoded = encodeAgyUserInputFrame("Hello\nworld");
		expect(encoded.endsWith("\n")).toBe(true);
		expect(JSON.parse(encoded)).toEqual({ event: "user", message: { content: "Hello\nworld" } });
	});

	test("parseAgyStreamLine decodes golden init, step_update, and result frames and skips diagnostics", () => {
		expect(parseAgyStreamLine("warning: --mode plan has no effect")).toBeUndefined();
		expect(parseAgyStreamLine("")).toBeUndefined();

		const init = parseAgyStreamLine(GOLDEN_INIT);
		expect(init).toEqual({
			event: "init",
			conversationId: "48712c01-a201-45b1-88c7-d08303037280",
			model: "gemini-4-neon-low",
			cwd: "/workspace",
			permissionMode: "request-review",
		});

		const toolDone = parseAgyStreamLine(GOLDEN_TOOL_DONE);
		expect(toolDone?.event).toBe("step_update");
		if (toolDone?.event === "step_update") {
			expect(toolDone.stepType).toBe("tool");
			expect(toolDone.toolName).toBe("run_command");
			expect(toolDone.state).toBe("DONE");
		}

		const resOk = parseAgyStreamLine(GOLDEN_RESULT_OK);
		expect(resOk).toEqual({
			event: "result",
			conversationId: "48712c01-a201-45b1-88c7-d08303037280",
			status: "SUCCESS",
			response: "Hello world!\n",
			durationSeconds: 1.3,
			numTurns: 1,
			usage: { inputTokens: 1000, outputTokens: 12, totalTokens: 1012 },
		});

		const resErr = parseAgyStreamLine(GOLDEN_RESULT_ERR);
		expect(resErr?.event).toBe("result");
		if (resErr?.event === "result") {
			expect(resErr.status).toBe("ERROR");
			expect(resErr.finishedReason).toBe("error");
			expect(resErr.error).toContain('missing the "event" field');
		}
	});

	test("CliTurnFrameTranslator maps full turn lifecycle to correlated TailFrames without duplicating final text", () => {
		const translator = new CliTurnFrameTranslator(
			{
				opRef: "gw-test-1",
				commandId: "cmd-1",
				turnId: "turn-1",
			},
			"agy",
		);
		const lines = [
			GOLDEN_INIT,
			GOLDEN_USER,
			GOLDEN_TOOL_ACTIVE,
			GOLDEN_TOOL_DONE,
			GOLDEN_DELTA_1,
			GOLDEN_DELTA_2,
			GOLDEN_RESULT_OK,
		];
		const frames = lines.flatMap((line) => {
			const ev = parseAgyStreamLine(line);
			return ev ? translator.push(ev) : [];
		});

		expect(frames.map((f) => f.kind)).toEqual([
			"agent_start",
			"activity",
			"tool_execution_start",
			"tool_execution_end",
			"progress",
			"message_end",
			"agent_end",
		]);
		const messageFrame = frames.find((f) => f.kind === "message_end");
		expect(messageFrame?.assistantText).toBe("Hello world!");
		expect(messageFrame?.receiptOpRef).toBe("gw-test-1");
		expect(frames.at(-1)?.idle).toBe(true);
	});

	test("CliTurnFrameTranslator emits agent_failed on ERROR result", () => {
		const translator = new CliTurnFrameTranslator({ opRef: "gw-err-1", commandId: "c1", turnId: "t1" }, "agy");
		const ev = parseAgyStreamLine(GOLDEN_RESULT_ERR);
		expect(ev).toBeDefined();
		const frames = ev ? translator.push(ev) : [];
		expect(frames.map((f) => f.kind)).toEqual(["agent_start", "agent_failed"]);
		expect(frames[1]?.idle).toBe(true);
	});

	test("parseAgyModelsOutput strips spinner carriage returns and ANSI codes", () => {
		const raw =
			"\r⠋ Fetching available models...\r⠙ Fetching available models...\r\x1b[32mgemini-4-neon-high\x1b[0m            Gemini Neon (High)\n" +
			"claude-opus-5-5-high          Claude Opus 5.5 (High)\n" +
			"gemini-4-neon-high            Duplicate ignored\n";
		expect(parseAgyModelsOutput(raw)).toEqual(["gemini-4-neon-high", "claude-opus-5-5-high"]);
	});

	test("resolveAgyModelAndEffort splits thinking suffixes and maps off/minimal", () => {
		expect(resolveAgyModelAndEffort("gemini-4-neon-high")).toEqual({ model: "gemini-4-neon-high" });
		expect(resolveAgyModelAndEffort("claude-opus-5-5:xhigh")).toEqual({
			model: "claude-opus-5-5",
			effort: "xhigh",
		});
		expect(resolveAgyModelAndEffort("gemini-4-neon-low:off", "medium")).toEqual({
			model: "gemini-4-neon-low",
			effort: "none",
		});
		expect(resolveAgyModelAndEffort({ preset: "gemini-4-carbon-medium" }, "high")).toEqual({
			model: "gemini-4-carbon-medium",
			effort: "high",
		});
		expect(resolveAgyModelAndEffort("google-antigravity/gemini-4-pro:high")).toEqual({
			model: "gemini-4-pro",
			effort: "high",
		});
	});
});
