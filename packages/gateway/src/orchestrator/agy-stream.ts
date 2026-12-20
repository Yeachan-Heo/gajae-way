import { AGY_EFFORT_LEVELS, type AgyEffortLevel, type GjcModelSelection } from "../config";
import { splitThinkingSuffix } from "./session-port";
import type { TailFrame } from "./tail-runner";

export interface AgyUsage {
	readonly inputTokens?: number;
	readonly outputTokens?: number;
	readonly thinkingTokens?: number;
	readonly cacheReadTokens?: number;
	readonly totalTokens?: number;
}

export type AgyStreamEvent =
	| {
			readonly event: "init";
			readonly conversationId: string;
			readonly model?: string;
			readonly cwd?: string;
			readonly permissionMode?: string;
	  }
	| {
			readonly event: "step_update";
			readonly conversationId: string;
			readonly stepIndex: number;
			readonly state: string;
			readonly stepType: string;
			readonly textDelta?: string;
			readonly toolName?: string;
			readonly toolInfo?: Record<string, unknown>;
			readonly durationSeconds?: number;
			readonly usage?: AgyUsage;
	  }
	| {
			readonly event: "result";
			readonly conversationId: string;
			readonly status: "SUCCESS" | "ERROR" | string;
			readonly response: string;
			readonly error?: string;
			readonly finishedReason?: string;
			readonly durationSeconds?: number;
			readonly numTurns?: number;
			readonly usage?: AgyUsage;
	  };

export interface AgyTurnCorrelation {
	readonly opRef: string;
	readonly commandId: string;
	readonly turnId: string;
}

/**
 * Encodes one user turn frame for `agy --input-format stream-json --output-format stream-json`.
 * Verified against agy v1.6.1: `{"event":"user","message":{"content":"..."}}`.
 */
export function encodeAgyUserInputFrame(content: string): string {
	return `${JSON.stringify({ event: "user", message: { content } })}\n`;
}

function parseUsage(raw: unknown): AgyUsage | undefined {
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
export function parseAgyStreamLine(line: string): AgyStreamEvent | undefined {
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
 * Per-turn accumulator that translates Agy NDJSON events into gajae-way TailFrames
 * (preserving step-level text assembly, tool start/update/end deduplication, and
 * terminal message_end + agent_end / agent_failed ordering).
 */
export class AgyTurnFrameTranslator {
	readonly #correlation: AgyTurnCorrelation;
	readonly #stepText = new Map<number, string>();
	readonly #startedTools = new Set<number>();
	readonly #finishedTools = new Set<number>();
	readonly #emittedMessages = new Set<number>();
	#started = false;
	#lastEmittedAssistantText: string | undefined;

	constructor(correlation: AgyTurnCorrelation) {
		this.#correlation = correlation;
	}

	push(event: AgyStreamEvent): TailFrame[] {
		const frames: TailFrame[] = [];
		const base = {
			receiptOpRef: this.#correlation.opRef,
			commandId: this.#correlation.commandId,
			turnId: this.#correlation.turnId,
		};

		if (event.event === "init") {
			if (!this.#started) {
				this.#started = true;
				frames.push({
					kind: "agent_start",
					rawKind: "agent_start",
					...base,
					payload: {
						conversationId: event.conversationId,
						...(event.model ? { model: event.model } : {}),
						...(event.cwd ? { cwd: event.cwd } : {}),
					},
					steerEcho: false,
					idle: false,
				});
			}
			return frames;
		}

		if (event.event === "step_update") {
			if (!this.#started) {
				this.#started = true;
				frames.push({
					kind: "agent_start",
					rawKind: "agent_start",
					...base,
					payload: { conversationId: event.conversationId },
					steerEcho: false,
					idle: false,
				});
			}
			if (event.stepType === "user_input") {
				frames.push({
					kind: "activity",
					rawKind: "user_input",
					...base,
					payload: { stepIndex: event.stepIndex, state: event.state },
					steerEcho: true,
					idle: false,
				});
				return frames;
			}
			if (event.stepType === "tool") {
				const toolName = event.toolName ?? "tool";
				const toolCallId = `${this.#correlation.opRef}:tool:${event.stepIndex}`;
				const args =
					event.toolInfo?.parameters && typeof event.toolInfo.parameters === "object"
						? (event.toolInfo.parameters as Record<string, unknown>)
						: {};
				if (!this.#startedTools.has(event.stepIndex)) {
					this.#startedTools.add(event.stepIndex);
					frames.push({
						kind: "tool_execution_start",
						rawKind: "tool_execution_start",
						...base,
						eventId: `${toolCallId}:start`,
						payload: {
							toolName,
							toolCallId,
							toolCallStarted: true,
							event_type: "tool_execution_start",
							event: { type: "tool_execution_start", toolCallId, toolName, args },
						},
						steerEcho: false,
						idle: false,
					});
				} else if (event.state !== "DONE" && event.state !== "ERROR" && event.state !== "FAILED") {
					frames.push({
						kind: "tool_execution_update",
						rawKind: "tool_execution_update",
						...base,
						eventId: `${toolCallId}:update`,
						payload: {
							toolName,
							toolCallId,
							event_type: "tool_execution_update",
							event: { type: "tool_execution_update", toolCallId, toolName, state: event.state },
						},
						steerEcho: false,
						idle: false,
					});
				}
				if (
					(event.state === "DONE" || event.state === "ERROR" || event.state === "FAILED") &&
					!this.#finishedTools.has(event.stepIndex)
				) {
					this.#finishedTools.add(event.stepIndex);
					frames.push({
						kind: "tool_execution_end",
						rawKind: "tool_execution_end",
						...base,
						eventId: `${toolCallId}:end`,
						payload: {
							toolName,
							toolCallId,
							event_type: "tool_execution_end",
							event: {
								type: "tool_execution_end",
								toolCallId,
								toolName,
								isError: event.state === "ERROR" || event.state === "FAILED",
							},
						},
						steerEcho: false,
						idle: false,
					});
				}
				return frames;
			}
			if (event.stepType === "agent_response") {
				const nextText = (this.#stepText.get(event.stepIndex) ?? "") + (event.textDelta ?? "");
				this.#stepText.set(event.stepIndex, nextText);
				if (event.state === "DONE" && !this.#emittedMessages.has(event.stepIndex)) {
					this.#emittedMessages.add(event.stepIndex);
					const trimmed = nextText.trim();
					if (trimmed.length > 0) {
						this.#lastEmittedAssistantText = trimmed;
						frames.push({
							kind: "message_end",
							rawKind: "message_end",
							...base,
							eventId: `${this.#correlation.opRef}:msg:${event.stepIndex}`,
							payload: {
								role: "assistant",
								event_type: "message_end",
								event: {
									type: "message_end",
									message: {
										role: "assistant",
										id: `${this.#correlation.opRef}:msg:${event.stepIndex}`,
										content: [{ type: "text", text: trimmed }],
									},
								},
							},
							assistantText: trimmed,
							steerEcho: false,
							idle: false,
						});
					}
				} else {
					frames.push({
						kind: "progress",
						rawKind: "message_update",
						...base,
						payload: { stepIndex: event.stepIndex, state: event.state },
						steerEcho: false,
						idle: false,
					});
				}
				return frames;
			}
			// thinking / checkpoint / other non-idle step updates count as progress so stalls reset.
			frames.push({
				kind: "progress",
				rawKind: `step_update:${event.stepType || "unknown"}`,
				...base,
				payload: { stepIndex: event.stepIndex, state: event.state, stepType: event.stepType },
				steerEcho: false,
				idle: false,
			});
			return frames;
		}

		if (event.event === "result") {
			if (!this.#started) {
				this.#started = true;
				frames.push({
					kind: "agent_start",
					rawKind: "agent_start",
					...base,
					payload: { conversationId: event.conversationId },
					steerEcho: false,
					idle: false,
				});
			}
			if (event.status === "SUCCESS") {
				const finalTrimmed = event.response.trim();
				if (finalTrimmed.length > 0 && finalTrimmed !== this.#lastEmittedAssistantText) {
					this.#lastEmittedAssistantText = finalTrimmed;
					frames.push({
						kind: "message_end",
						rawKind: "message_end",
						...base,
						eventId: `${this.#correlation.opRef}:result`,
						payload: {
							role: "assistant",
							event_type: "message_end",
							event: {
								type: "message_end",
								message: {
									role: "assistant",
									id: `${this.#correlation.opRef}:result`,
									content: [{ type: "text", text: finalTrimmed }],
								},
							},
						},
						assistantText: finalTrimmed,
						steerEcho: false,
						idle: false,
					});
				}
				frames.push({
					kind: "agent_end",
					rawKind: "agent_end",
					...base,
					payload: {
						outcome: { reason: event.finishedReason ?? "end_turn" },
						...(event.usage ? { usage: event.usage } : {}),
					},
					steerEcho: false,
					idle: true,
				});
			} else {
				frames.push({
					kind: "agent_failed",
					rawKind: "agent_failed",
					...base,
					payload: {
						error: {
							code: event.finishedReason ?? "agy_turn_failed",
							message: event.error ?? `agy turn ended with status ${event.status}`,
						},
					},
					steerEcho: false,
					idle: true,
				});
			}
		}

		return frames;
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
