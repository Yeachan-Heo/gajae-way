import { stripCliProviderPrefix } from "@gajae-gateway/protocol";
import type { CodexEngineConfig } from "../config";
import type { CliRuntimeAdapter } from "./cli-client";
import type { CliStreamEvent, CliTurnDecoder } from "./cli-stream";
import { type CliTurnAdapter, selectorOf } from "./cli-turn-adapter";
import { splitThinkingSuffix } from "./session-port";

type Json = Record<string, unknown>;

function asRecord(value: unknown): Json | undefined {
	return value !== null && typeof value === "object" && !Array.isArray(value) ? (value as Json) : undefined;
}

function text(value: unknown): string | undefined {
	return typeof value === "string" && value.length > 0 ? value : undefined;
}

/** Model ids from `codex debug models`, without the ones Codex hides from its own picker. */
export function parseCodexModels(stdout: string): string[] {
	const models = asRecord(JSON.parse(stdout))?.models;
	if (!Array.isArray(models)) throw new Error("codex debug models returned no model catalog");
	return models
		.map(asRecord)
		.filter((model) => model?.visibility === "list")
		.map((model) => text(model?.slug))
		.filter((slug): slug is string => slug !== undefined);
}

export const codexRuntimeAdapter: CliRuntimeAdapter = {
	engine: "codex",
	async listModels(run) {
		const result = await run(["debug", "models"]);
		if (result.exitCode !== 0) throw new Error(`codex debug models exited ${result.exitCode}`);
		return parseCodexModels(result.stdout);
	},
};

/** Codex wraps a provider refusal as a JSON string inside its message. */
function errorDetail(raw: string): { readonly code?: string; readonly message: string } {
	let parsed: Json | undefined;
	try {
		parsed = asRecord(asRecord(JSON.parse(raw))?.error);
	} catch {
		/* a plain-text message */
	}
	const code = text(parsed?.code);
	return { ...(code ? { code } : {}), message: text(parsed?.message) ?? raw };
}

/** The tool name and parameters of a thread item, or undefined for an item that is not a tool call. */
function toolOf(item: Json): { readonly toolName: string; readonly parameters: Json } | undefined {
	switch (item.type) {
		case "command_execution":
			return { toolName: "bash", parameters: { command: item.command } };
		case "file_change":
			return { toolName: "edit", parameters: { changes: item.changes } };
		case "web_search":
			return { toolName: "web_search", parameters: { query: item.query } };
		case "mcp_tool_call":
			return {
				toolName: [text(item.server), text(item.tool)].filter(Boolean).join(".") || "mcp",
				parameters: asRecord(item.arguments) ?? {},
			};
		default:
			return undefined;
	}
}

/**
 * Decodes `codex exec --json` lines (verified against 0.153.4). `error` events
 * and `error` items also report warnings and reconnects, so only `turn.failed`
 * ends a turn. `turn.completed` usage is cumulative over the thread and says
 * nothing about the current context size, so it is not reported.
 */
export class CodexTurnDecoder implements CliTurnDecoder {
	readonly #steps = new Map<string, number>();
	#conversationId = "";
	#reply = "";
	#lastError: string | undefined;

	get lastError(): string | undefined {
		return this.#lastError;
	}

	push(line: string): readonly CliStreamEvent[] {
		const trimmed = line.trim();
		if (!trimmed.startsWith("{")) return [];
		let record: Json | undefined;
		try {
			record = asRecord(JSON.parse(trimmed));
		} catch {
			return [];
		}
		if (!record) return [];
		const conversationId = this.#conversationId;
		switch (record.type) {
			case "thread.started":
				this.#conversationId = text(record.thread_id) ?? "";
				return [{ event: "init", conversationId: this.#conversationId }];
			case "turn.completed":
				return [{ event: "result", conversationId, status: "SUCCESS", response: this.#reply }];
			case "turn.failed": {
				const raw = text(asRecord(record.error)?.message) ?? this.#lastError ?? "codex turn failed";
				const { code, message } = errorDetail(raw);
				return [
					{
						event: "result",
						conversationId,
						status: "ERROR",
						response: "",
						error: message,
						finishedReason: `codex_${code ?? "turn_failed"}`,
					},
				];
			}
			case "error":
				this.#lastError = text(record.message) ?? this.#lastError;
				return [this.#progress("error")];
			case "item.started":
			case "item.updated":
			case "item.completed": {
				const item = asRecord(record.item);
				return item ? [this.#item(item, record.type === "item.completed")] : [];
			}
			default:
				return [this.#progress(text(record.type) ?? "unknown")];
		}
	}

	#progress(stepType: string): CliStreamEvent {
		return {
			event: "step_update",
			conversationId: this.#conversationId,
			stepIndex: -1,
			state: "RUNNING",
			stepType,
		};
	}

	#item(item: Json, completed: boolean): CliStreamEvent {
		const id = text(item.id) ?? `anonymous-${this.#steps.size}`;
		const stepIndex = this.#steps.get(id) ?? this.#steps.size;
		this.#steps.set(id, stepIndex);
		const base = { event: "step_update", conversationId: this.#conversationId, stepIndex } as const;
		if (item.type === "agent_message" && completed) {
			this.#reply = text(item.text) ?? "";
			return { ...base, state: "DONE", stepType: "agent_response", textDelta: this.#reply };
		}
		const tool = toolOf(item);
		if (!tool) return this.#progress(text(item.type) ?? "unknown");
		const failed = item.status === "failed" || item.status === "declined";
		return {
			...base,
			state: completed ? (failed ? "ERROR" : "DONE") : "RUNNING",
			stepType: "tool",
			toolName: tool.toolName,
			toolInfo: { parameters: tool.parameters },
		};
	}
}

/** Launches one `codex exec` process per turn and resumes the thread by its native id. */
export function codexTurnAdapter(config: CodexEngineConfig): CliTurnAdapter {
	return {
		engine: "codex",
		transport: "per-turn",
		alwaysReportsResult: true,
		buildArgs(launch) {
			// The persona workspace is not a git repository, which Codex otherwise refuses.
			const args = ["exec", "--json", "--skip-git-repo-check"];
			// Turns run unattended: no approvals and no sandbox, so `launch.addDirs` needs no flag.
			// Project `.codex/` config, hooks, and MCP servers are skipped unless the operator
			// explicitly trusted the worktree in their own Codex config, and non-managed hooks
			// still require explicit hook trust (we never pass --dangerously-bypass-hook-trust).
			args.push("--dangerously-bypass-approvals-and-sandbox");
			if (launch.model) args.push("--model", launch.model);
			if (launch.effort) args.push("--config", `model_reasoning_effort="${launch.effort}"`);
			if (launch.conversationId) args.push("resume");
			for (const path of launch.imagePaths) args.push(`--image=${path}`);
			// `--` ends the variadic --image list before the positionals; `-` reads the prompt from stdin.
			args.push("--");
			if (launch.conversationId) args.push(launch.conversationId);
			args.push("-");
			return args;
		},
		encodePrompt: (prompt) => prompt,
		createDecoder: () => new CodexTurnDecoder(),
		resolveModel(selection) {
			const selector = selectorOf(selection);
			const { model, thinking } = selector
				? splitThinkingSuffix(stripCliProviderPrefix("codex", selector))
				: { model: undefined, thinking: undefined };
			const effort = thinking === "minimal" ? "low" : (thinking ?? config.effort);
			return { ...(model ? { model } : {}), ...(effort ? { effort } : {}) };
		},
		isTurnCommand: (command) => command.includes("exec --json"),
		isMissingConversation: (error, conversationId) =>
			error.includes(`no rollout found for thread id ${conversationId}`),
	};
}
