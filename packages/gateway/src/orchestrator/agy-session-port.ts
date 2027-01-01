import type { AgyEngineConfig } from "../config";
import type { AgyClient } from "./agy-client";
import { encodeAgyUserInputFrame, parseAgyStreamLine, resolveAgyModelAndEffort } from "./agy-stream";
import { CliSessionPort, type CliSessionPortOptions } from "./cli-session-port";
import type { CliTurnAdapter } from "./cli-turn-adapter";

export interface AgySessionPortOptions extends Omit<CliSessionPortOptions, "adapter" | "addDirs"> {
	readonly client: AgyClient;
	readonly config: AgyEngineConfig;
}

/** Launches Antigravity CLI turns with structured NDJSON on both stdin and stdout. */
function agyTurnAdapter(config: AgyEngineConfig, serverMode: AgyClient["serverMode"]): CliTurnAdapter {
	return {
		engine: "agy",
		transport: config.transport ?? "per-turn",
		buildArgs(launch) {
			const args: string[] = [];
			// Note: agy v1.6.1 rejects `--server` in non-interactive stream-json mode
			// ("--server is only supported for interactive local sessions"). Only pass
			// `--no-server` when embedded mode is explicitly requested; otherwise omit
			// the flag so headless stream-json runs cleanly and persists conversations
			// by `--conversation <id>`.
			if (serverMode === "embedded") args.push("--no-server");
			args.push("--input-format", "stream-json", "--output-format", "stream-json");
			if (launch.conversationId) args.push("--conversation", launch.conversationId);
			if (launch.model) args.push("--model", launch.model);
			if (launch.effort) args.push("--effort", launch.effort);
			if (config.mode) args.push("--mode", config.mode);
			if (config.sandbox !== false) args.push("--sandbox");
			if (config.dangerouslySkipPermissions === true) args.push("--dangerously-skip-permissions");
			if (config.disableSlashCommands === true) args.push("--disable-slash-commands");
			if (config.settingsFile) args.push("--settings", config.settingsFile);
			for (const dir of launch.addDirs) args.push("--add-dir", dir);
			return args;
		},
		encodePrompt: encodeAgyUserInputFrame,
		createDecoder: () => ({
			push(line) {
				const event = parseAgyStreamLine(line);
				return event ? [event] : [];
			},
		}),
		resolveModel: (selection) => resolveAgyModelAndEffort(selection, config.effort),
		isTurnCommand: (command) =>
			command.includes("--input-format stream-json") && command.includes("--output-format stream-json"),
		// Compaction runs without a TTY, where agy refuses to change a conversation
		// unless `--yes` is passed. Keep the flag before the id so it is read as a
		// flag even by a parser that stops at the first positional argument.
		compactArgs: (conversationId) => ["conversations", "compact", "--yes", conversationId],
		verifyCompactionEffect: true,
		compactionFailureDetail: true,
	};
}

/** CliSessionPort for the Antigravity CLI. */
export class AgySessionPort extends CliSessionPort {
	constructor(options: AgySessionPortOptions) {
		const { config, ...port } = options;
		super({ ...port, adapter: agyTurnAdapter(config, options.client.serverMode), addDirs: config.addDirs });
	}
}
