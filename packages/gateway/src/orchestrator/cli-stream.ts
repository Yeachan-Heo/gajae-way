import type { CliEngine } from "@gajae-gateway/protocol";
import type { UsageLimit } from "@gajae-gateway/subsession";
import type { TailFrame } from "./tail-runner";

export interface CliUsage {
	readonly inputTokens?: number;
	readonly outputTokens?: number;
	readonly thinkingTokens?: number;
	readonly cacheReadTokens?: number;
	readonly totalTokens?: number;
	/** Share of the model's context window in use, when the CLI reports the window. */
	readonly contextPercent?: number;
}

export type CliStreamEvent =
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
			readonly usage?: CliUsage;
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
			/** The CLI started this run itself, for example to report finished background work. */
			readonly autonomous?: true;
			readonly usage?: CliUsage;
			/** The usage window that refused the turn, when the CLI named it. */
			readonly usageLimit?: UsageLimit;
	  };

/** Turns one CLI process's stdout lines into normalized events; one decoder serves one process. */
export interface CliTurnDecoder {
	push(line: string): readonly CliStreamEvent[];
	/** The last error the CLI reported on stdout, for a process that exits without a result. */
	readonly lastError?: string;
}

export interface CliTurnCorrelation {
	readonly opRef: string;
	readonly commandId: string;
	readonly turnId: string;
}

/**
 * Per-turn accumulator that translates normalized CLI stream events into gajae-way TailFrames
 * (preserving step-level text assembly, tool start/update/end deduplication, and
 * terminal message_end + agent_end / agent_failed ordering).
 */
export class CliTurnFrameTranslator {
	readonly #correlation: CliTurnCorrelation;
	readonly #engine: CliEngine;
	readonly #stepText = new Map<number, string>();
	readonly #startedTools = new Set<number>();
	readonly #finishedTools = new Set<number>();
	readonly #emittedMessages = new Set<number>();
	#started = false;
	#lastEmittedAssistantText: string | undefined;

	constructor(correlation: CliTurnCorrelation, engine: CliEngine) {
		this.#correlation = correlation;
		this.#engine = engine;
	}

	push(event: CliStreamEvent): TailFrame[] {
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
							code: event.finishedReason ?? `${this.#engine}_turn_failed`,
							message: event.error ?? `${this.#engine} turn ended with status ${event.status}`,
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
