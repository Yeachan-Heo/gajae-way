import type { AgyServerMode } from "../config";
import { parseAgyModelsOutput } from "./agy-stream";
import { CliClient, type CliClientOptions, type CliServerStatus } from "./cli-client";

export interface AgyClientOptions extends CliClientOptions {
	readonly serverMode?: AgyServerMode;
}

/**
 * Parses `agy server status` output.
 * Inactive reports `Status: inactive`; active reports `Status: running` / `active` with optional PID.
 */
export function parseAgyServerStatus(exitCode: number, stdout: string, stderr: string): CliServerStatus {
	const raw = `${stdout}\n${stderr}`.trim();
	if (exitCode !== 0) return { active: false, raw };
	const statusMatch = raw.match(/status\s*:\s*([a-z0-9_-]+)/i);
	const statusWord = statusMatch?.[1]?.toLowerCase();
	const active =
		statusWord !== undefined
			? statusWord === "running" || statusWord === "active" || statusWord === "online" || statusWord === "ready"
			: /\b(?:running|active|listening)\b/i.test(raw) && !/\b(?:inactive|stopped|not running)\b/i.test(raw);
	const pidMatch = raw.match(/\bpid\s*[:=]\s*(\d+)/i);
	const pid = pidMatch?.[1] ? Number.parseInt(pidMatch[1], 10) : undefined;
	return {
		active,
		...(pid !== undefined && Number.isSafeInteger(pid) && pid > 0 ? { pid } : {}),
		raw,
	};
}

/**
 * CliClient for the Antigravity CLI. In "attached" mode availability follows
 * the detached shared server (`agy server`); "embedded" mode has none.
 */
export class AgyClient extends CliClient {
	readonly serverMode: AgyServerMode;

	constructor(options: AgyClientOptions) {
		const serverMode = options.serverMode ?? "attached";
		super(options, {
			engine: "agy",
			probeServer: async (run) => {
				if (serverMode === "embedded") return { active: true, pid: process.pid, raw: "Status: embedded" };
				const result = await run(["server", "status"]);
				return parseAgyServerStatus(result.exitCode, result.stdout, result.stderr);
			},
			listModels: async (run) => {
				const result = await run(["models"]);
				if (result.exitCode !== 0) throw new Error(`agy models exited ${result.exitCode}`);
				return parseAgyModelsOutput(result.stdout);
			},
		});
		this.serverMode = serverMode;
	}
}
