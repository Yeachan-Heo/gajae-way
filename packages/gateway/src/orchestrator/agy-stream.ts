import { AGY_EFFORT_LEVELS, type AgyEffortLevel, type GjcModelSelection } from "../config";
import type { CliStreamEvent, CliTurnDecoder, CliUsage } from "./cli-stream";
import { splitThinkingSuffix } from "./session-port";

/**
 * Encodes one user turn frame for `agy --input-format stream-json --output-format stream-json`.
 * Verified against agy v1.6.1: `{"event":"user","message":{"content":"..."}}`.
 */
export function encodeAgyUserInputFrame(content: string): string {
	return `${JSON.stringify({ event: "user", message: { content } })}\n`;
}

function parseUsage(raw: unknown): CliUsage | undefined {
	if (!raw || typeof raw !== "object" || Array.isArray(raw)) return undefined;
	const u = raw as Record<string, unknown>;
	const pick = (k: string): number | undefined =>
		typeof u[k] === "number" && Number.isFinite(u[k] as number) ? (u[k] as number) : undefined;
	const inputTokens = pick("input_tokens");
	const outputTokens = pick("output_tokens");
	const thinkingTokens = pick("thinking_tokens");
	const cacheReadTokens = pick("cache_read_tokens");
	const totalTokens = pick("total_tokens");
	if (
		inputTokens === undefined &&
		outputTokens === undefined &&
		thinkingTokens === undefined &&
		cacheReadTokens === undefined &&
		totalTokens === undefined
	)
		return undefined;
	return {
		...(inputTokens === undefined ? {} : { inputTokens }),
		...(outputTokens === undefined ? {} : { outputTokens }),
		...(thinkingTokens === undefined ? {} : { thinkingTokens }),
		...(cacheReadTokens === undefined ? {} : { cacheReadTokens }),
		...(totalTokens === undefined ? {} : { totalTokens }),
	};
}

function extractConversationId(obj: Record<string, unknown>, nested?: Record<string, unknown>): string {
	for (const candidate of [nested?.conversation_id, nested?.session_id, obj.conversation_id, obj.session_id]) {
		if (typeof candidate === "string" && candidate.length > 0) return candidate;
	}
	return "";
}

/**
 * Parses one NDJSON line emitted by `agy --output-format stream-json`.
 * Non-JSON diagnostic lines (such as CLI warnings on stdout) return undefined.
 */
export function parseAgyStreamLine(line: string): CliStreamEvent | undefined {
	const trimmed = line.trim();
	if (!trimmed.startsWith("{")) return undefined;
	let parsed: unknown;
	try {
		parsed = JSON.parse(trimmed);
	} catch {
		return undefined;
	}
	if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return undefined;
	const record = parsed as Record<string, unknown>;
	const event = typeof record.event === "string" ? record.event : typeof record.type === "string" ? record.type : "";

	if (event === "init") {
		const init =
			record.init && typeof record.init === "object" && !Array.isArray(record.init)
				? (record.init as Record<string, unknown>)
				: undefined;
		const conversationId = extractConversationId(record, init);
		return {
			event: "init",
			conversationId,
			...(typeof init?.model === "string" ? { model: init.model } : {}),
			...(typeof init?.cwd === "string" ? { cwd: init.cwd } : {}),
			...(typeof init?.permission_mode === "string" ? { permissionMode: init.permission_mode } : {}),
		};
	}

	if (event === "step_update") {
		const body =
			record.step_update && typeof record.step_update === "object" && !Array.isArray(record.step_update)
				? (record.step_update as Record<string, unknown>)
				: record;
		const conversationId = extractConversationId(record, body);
		const stepIndex = typeof body.step_index === "number" && Number.isInteger(body.step_index) ? body.step_index : -1;
		const state = typeof body.state === "string" ? body.state : "";
		const stepType = typeof body.step_type === "string" ? body.step_type : "";
		const textDelta = typeof body.text_delta === "string" ? body.text_delta : undefined;
		const toolInfo =
			body.tool_info && typeof body.tool_info === "object" && !Array.isArray(body.tool_info)
				? (body.tool_info as Record<string, unknown>)
				: undefined;
		const toolName =
			typeof body.tool_name === "string"
				? body.tool_name
				: typeof toolInfo?.name === "string"
					? toolInfo.name
					: undefined;
		const durationSeconds =
			typeof body.duration_seconds === "number" && Number.isFinite(body.duration_seconds)
				? body.duration_seconds
				: undefined;
		const usage = parseUsage(body.usage);
		return {
			event: "step_update",
			conversationId,
			stepIndex,
			state,
			stepType,
			...(textDelta === undefined ? {} : { textDelta }),
			...(toolName === undefined ? {} : { toolName }),
			...(toolInfo === undefined ? {} : { toolInfo }),
			...(durationSeconds === undefined ? {} : { durationSeconds }),
			...(usage === undefined ? {} : { usage }),
		};
	}

	if (event === "result") {
		const body =
			record.result && typeof record.result === "object" && !Array.isArray(record.result)
				? (record.result as Record<string, unknown>)
				: record;
		const conversationId = extractConversationId(record, body);
		const status = typeof body.status === "string" ? body.status : "ERROR";
		const response = typeof body.response === "string" ? body.response : "";
		const error = typeof body.error === "string" && body.error.length > 0 ? body.error : undefined;
		const finishedReason =
			typeof body.finished_reason === "string" && body.finished_reason.length > 0 ? body.finished_reason : undefined;
		const durationSeconds =
			typeof body.duration_seconds === "number" && Number.isFinite(body.duration_seconds)
				? body.duration_seconds
				: undefined;
		const numTurns =
			typeof body.num_turns === "number" && Number.isInteger(body.num_turns) ? body.num_turns : undefined;
		const usage = parseUsage(body.usage);
		return {
			event: "result",
			conversationId,
			status,
			response,
			...(error === undefined ? {} : { error }),
			...(finishedReason === undefined ? {} : { finishedReason }),
			...(durationSeconds === undefined ? {} : { durationSeconds }),
			...(numTurns === undefined ? {} : { numTurns }),
			...(usage === undefined ? {} : { usage }),
		};
	}

	return undefined;
}

/**
 * Decodes one agy process's output (verified against 1.6.7). The usage on a
 * result adds up every request the conversation ever made, so it grows without
 * bound; the context size is what the last model request read and wrote.
 */
export class AgyTurnDecoder implements CliTurnDecoder {
	#contextTokens: number | undefined;

	push(line: string): readonly CliStreamEvent[] {
		const event = parseAgyStreamLine(line);
		if (!event) return [];
		if (event.event === "step_update" && event.usage) {
			const { inputTokens = 0, cacheReadTokens = 0, outputTokens = 0 } = event.usage;
			// A checkpoint replaced the history it was computed from; the next request shows the new size.
			this.#contextTokens = event.stepType === "checkpoint" ? undefined : inputTokens + cacheReadTokens + outputTokens;
		}
		if (event.event !== "result") return [event];
		const { usage: _cumulative, ...result } = event;
		return [
			{
				...result,
				...(this.#contextTokens === undefined ? {} : { usage: { totalTokens: this.#contextTokens } }),
				// agy reports being stopped as an ordinary error; the turn was cut off and may already have acted.
				...(event.status !== "SUCCESS" && event.finishedReason === "interrupted"
					? { finishedReason: "agy_interrupted" }
					: {}),
			},
		];
	}
}

const ANSI_ESCAPE_RE = new RegExp(`${String.fromCharCode(0x1b)}\\[[0-9;?]*[A-Za-z]`, "g");

/**
 * Strips terminal spinner carriage-return segments and ANSI escapes from `agy models`
 * output and returns the ordered model IDs (first whitespace-delimited column).
 */
export function parseAgyModelsOutput(stdout: string): string[] {
	const cleaned = stdout
		.replace(ANSI_ESCAPE_RE, "")
		.split("\n")
		.map((rawLine) => {
			// Spinner frames overwrite on `\r`; keep only the segment after the last `\r`.
			const lastCr = rawLine.lastIndexOf("\r");
			return (lastCr >= 0 ? rawLine.slice(lastCr + 1) : rawLine).trim();
		});
	const ids: string[] = [];
	const seen = new Set<string>();
	for (const line of cleaned) {
		if (!line) continue;
		if (/^(?:fetching|loading|available|model\b|---)/i.test(line)) continue;
		const [id] = line.split(/\s+/);
		if (!id || !/^[a-z0-9][a-z0-9._:/-]{1,127}$/i.test(id)) continue;
		if (seen.has(id)) continue;
		seen.add(id);
		ids.push(id);
	}
	return ids;
}

const EFFORT_SET = new Set<string>(AGY_EFFORT_LEVELS);

/**
 * Maps a gajae-way model selection (`model` or `model:effort`, or `{ preset }`)
 * into `agy` `--model` and `--effort` flag values.
 */
export function resolveAgyModelAndEffort(
	selection: GjcModelSelection | undefined,
	defaultEffort?: AgyEffortLevel,
): { readonly model?: string; readonly effort?: AgyEffortLevel } {
	if (selection === undefined) {
		return defaultEffort ? { effort: defaultEffort } : {};
	}
	const raw = typeof selection === "string" ? selection.trim() : selection.preset.trim();
	if (!raw) return defaultEffort ? { effort: defaultEffort } : {};
	const split = splitThinkingSuffix(raw);
	let model = split.model;
	if (model.startsWith("google-antigravity/")) model = model.slice("google-antigravity/".length);
	const thinking = split.thinking;
	let effort = defaultEffort;
	if (thinking !== undefined) {
		if (thinking === "off") effort = "none";
		else if (thinking === "minimal") effort = "low";
		else if (EFFORT_SET.has(thinking)) effort = thinking as AgyEffortLevel;
	}
	return {
		model,
		...(effort ? { effort } : {}),
	};
}
