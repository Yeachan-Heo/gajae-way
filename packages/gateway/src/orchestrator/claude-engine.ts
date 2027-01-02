import { stripCliProviderPrefix } from "@gajae-gateway/protocol";
import type { UsageLimit } from "@gajae-gateway/subsession";
import type { ClaudeEngineConfig } from "../config";
import type { CliRuntimeAdapter } from "./cli-client";
import type { CliStreamEvent, CliTurnDecoder } from "./cli-stream";
import { type CliTurnAdapter, selectorOf } from "./cli-turn-adapter";
import { splitThinkingSuffix } from "./session-port";

/** Claude Code has no catalog command; `--model` documents these aliases for the latest of each family. */
const CLAUDE_MODEL_ALIASES = ["fable", "opus", "sonnet", "haiku"] as const;

export const claudeRuntimeAdapter: CliRuntimeAdapter = {
	engine: "claude",
	listModels: async () => [...CLAUDE_MODEL_ALIASES],
};

type Json = Record<string, unknown>;

function asRecord(value: unknown): Json | undefined {
	return value !== null && typeof value === "object" && !Array.isArray(value) ? (value as Json) : undefined;
}

function text(value: unknown): string | undefined {
	return typeof value === "string" && value.length > 0 ? value : undefined;
}

/** `rate_limit_info`: which usage window, and when it resets in epoch seconds. */
function usageLimit(info: Json | undefined): UsageLimit | undefined {
	const window = text(info?.rateLimitType);
	const resetsAt = info?.resetsAt;
	return window && typeof resetsAt === "number" && Number.isFinite(resetsAt) && resetsAt > 0
		? { window, resetsAtMs: resetsAt * 1000 }
		: undefined;
}

function blocks(message: Json | undefined): Json[] {
	return Array.isArray(message?.content)
		? message.content.map(asRecord).filter((block): block is Json => block !== undefined)
		: [];
}

/** Context size after one API response: everything it read plus what it wrote. */
function contextTokens(usage: Json | undefined): number | undefined {
	if (!usage) return undefined;
	let total = 0;
	for (const key of ["input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens", "output_tokens"]) {
		const value = usage[key];
		if (typeof value === "number" && Number.isFinite(value)) total += value;
	}
	return total > 0 ? total : undefined;
}

/**
 * Decodes `claude -p --output-format stream-json` lines (verified against
 * 2.1.266). A subagent's messages carry `parent_tool_use_id` and count only as
 * progress, and an API error arrives as a synthetic assistant message that must
 * never be delivered as the agent's reply.
 */
export class ClaudeTurnDecoder implements CliTurnDecoder {
	readonly #tools = new Map<string, { readonly stepIndex: number; readonly toolName: string }>();
	#steps = 0;
	#contextTokens: number | undefined;
	#model: string | undefined;
	#errorCode: string | undefined;
	#usageLimit: UsageLimit | undefined;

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
		const conversationId = text(record.session_id) ?? "";
		if (record.type === "system" && record.subtype === "init")
			return [
				{
					event: "init",
					conversationId,
					...(text(record.model) ? { model: record.model as string } : {}),
					...(text(record.cwd) ? { cwd: record.cwd as string } : {}),
					...(text(record.permissionMode) ? { permissionMode: record.permissionMode as string } : {}),
				},
			];
		if (record.type === "result") return [this.#result(record, conversationId)];
		if (record.type === "rate_limit_event") {
			// Also sent as a warning while usage is still allowed.
			const info = asRecord(record.rate_limit_info);
			if (info?.status === "rejected") this.#usageLimit = usageLimit(info) ?? this.#usageLimit;
		}
		if (!record.parent_tool_use_id) {
			if (record.type === "assistant") return this.#assistant(record, conversationId);
			if (record.type === "user") return this.#toolResults(record, conversationId);
		}
		return [this.#progress(conversationId, text(record.type) ?? "unknown")];
	}

	#progress(conversationId: string, stepType: string): CliStreamEvent {
		return { event: "step_update", conversationId, stepIndex: -1, state: "RUNNING", stepType };
	}

	#assistant(record: Json, conversationId: string): CliStreamEvent[] {
		if (record.error !== undefined || record.is_api_error_message === true) {
			this.#errorCode = text(record.error);
			this.#usageLimit = usageLimit(asRecord(asRecord(record.api_error_params)?.rate_limit_info)) ?? this.#usageLimit;
			return [this.#progress(conversationId, "api_error")];
		}
		const message = asRecord(record.message);
		this.#model = text(message?.model) ?? this.#model;
		this.#contextTokens = contextTokens(asRecord(message?.usage)) ?? this.#contextTokens;
		return blocks(message).map((block): CliStreamEvent => {
			if (block.type === "text")
				return {
					event: "step_update",
					conversationId,
					stepIndex: this.#steps++,
					state: "DONE",
					stepType: "agent_response",
					textDelta: text(block.text) ?? "",
				};
			const id = text(block.id);
			if (block.type !== "tool_use" || !id) return this.#progress(conversationId, text(block.type) ?? "unknown");
			const tool = { stepIndex: this.#steps++, toolName: text(block.name) ?? "tool" };
			this.#tools.set(id, tool);
			return {
				event: "step_update",
				conversationId,
				...tool,
				state: "RUNNING",
				stepType: "tool",
				toolInfo: { parameters: asRecord(block.input) ?? {} },
			};
		});
	}

	#toolResults(record: Json, conversationId: string): CliStreamEvent[] {
		return blocks(asRecord(record.message)).flatMap((block): CliStreamEvent[] => {
			const tool = block.type === "tool_result" ? this.#tools.get(text(block.tool_use_id) ?? "") : undefined;
			if (!tool) return [];
			return [
				{
					event: "step_update",
					conversationId,
					...tool,
					state: block.is_error === true ? "ERROR" : "DONE",
					stepType: "tool",
				},
			];
		});
	}

	/** The gateway resends the persona when this share drops, so it must follow the CLI's own compaction. */
	#usage(record: Json): { readonly usage?: { readonly totalTokens: number; readonly contextPercent?: number } } {
		const totalTokens = this.#contextTokens;
		if (totalTokens === undefined) return {};
		// Messages name the canonical model; usage is keyed by the selected variant, such as `claude-opus-5[1m]`.
		const window = Object.entries(asRecord(record.modelUsage) ?? {})
			.map(([name, value]) => ({ name, entry: asRecord(value) }))
			.find(({ name, entry }) => name === this.#model || entry?.canonicalModel === this.#model)?.entry?.contextWindow;
		if (typeof window !== "number" || !(window > 0)) return { usage: { totalTokens } };
		return { usage: { totalTokens, contextPercent: Math.round((100 * totalTokens) / window) } };
	}

	#result(record: Json, conversationId: string): CliStreamEvent {
		const usage = {
			...this.#usage(record),
			...(asRecord(record.origin)?.kind === "task-notification" ? { autonomous: true as const } : {}),
		};
		const subtype = text(record.subtype) ?? "unknown";
		if (subtype === "success" && record.is_error !== true)
			return {
				event: "result",
				conversationId,
				status: "SUCCESS",
				response: text(record.result) ?? "",
				...(text(record.stop_reason) ? { finishedReason: record.stop_reason as string } : {}),
				...usage,
			};
		const errors = Array.isArray(record.errors)
			? record.errors.filter((item): item is string => typeof item === "string")
			: [];
		const reason = this.#errorCode ?? (subtype === "success" ? "turn_failed" : subtype);
		const limit = reason === "rate_limit" ? this.#usageLimit : undefined;
		this.#errorCode = undefined;
		this.#usageLimit = undefined;
		return {
			event: "result",
			conversationId,
			status: "ERROR",
			response: "",
			error: errors.join("; ") || text(record.result) || `claude turn ended with ${subtype}`,
			finishedReason: `claude_${reason}`,
			...(limit ? { usageLimit: limit } : {}),
			...usage,
		};
	}
}

/** Shorter than the persona actor's stalled-turn cutoff, so a finished reply settles as a success. */
const BACKGROUND_WORK_GRACE_MS = 10 * 60_000;

/** Launches one `claude -p` process per turn and resumes the session by its native id. */
export function claudeTurnAdapter(config: ClaudeEngineConfig): CliTurnAdapter {
	return {
		engine: "claude",
		transport: "per-turn",
		alwaysReportsResult: true,
		// Background work started by the turn can report again after the first result.
		resultGraceMs: BACKGROUND_WORK_GRACE_MS,
		// Conversations started before `--setting-sources user` may carry repository
		// instructions in their transcripts, so only conversations stamped under this
		// policy are eligible for `--resume`.
		conversationPolicyVersion: "user-settings-only-1",
		buildArgs(launch) {
			// `--verbose` is required by stream-json output. Turns run unattended, so
			// permission checks are skipped; a prompt that survives that (an explicit
			// `ask` rule) is denied instead of awaited.
			const args = ["-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose"];
			args.push("--dangerously-skip-permissions", "--permission-prompts", "none");
			// Turns run in an untrusted repository worktree: load only the operator's
			// user settings, never project or project-local settings from the working
			// directory or --add-dir directories (hooks, .mcp.json servers, plugins,
			// and project CLAUDE.md/rules).
			args.push("--setting-sources", "user");
			if (launch.conversationId) args.push("--resume", launch.conversationId);
			if (launch.model) args.push("--model", launch.model);
			if (launch.effort) args.push("--effort", launch.effort);
			if (config.settingsFile) args.push("--settings", config.settingsFile);
			for (const tool of config.disallowedTools ?? []) args.push("--disallowed-tools", tool);
			for (const dir of launch.addDirs) args.push("--add-dir", dir);
			return args;
		},
		encodePrompt: (prompt) =>
			`${JSON.stringify({ type: "user", message: { role: "user", content: prompt }, parent_tool_use_id: null })}\n`,
		createDecoder: () => new ClaudeTurnDecoder(),
		resolveModel(selection) {
			const selector = selectorOf(selection);
			const { model, thinking } = selector
				? splitThinkingSuffix(stripCliProviderPrefix("claude", selector))
				: { model: undefined, thinking: undefined };
			const effort = thinking === "minimal" ? "low" : (thinking ?? config.effort);
			return { ...(model ? { model } : {}), ...(effort ? { effort } : {}) };
		},
		isTurnCommand: (command) => command.includes("--output-format stream-json"),
		isMissingConversation: (error, conversationId) =>
			error.includes(`No conversation found with session ID: ${conversationId}`),
	};
}
