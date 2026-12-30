import { mkdir } from "node:fs/promises";
import { homeLayout } from "@gajae-gateway/home";
import type { CliEngine } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../config";
import { AgyClient } from "./agy-client";
import { AgySessionPort } from "./agy-session-port";
import { claudeRuntimeAdapter, claudeTurnAdapter } from "./claude-engine";
import { CliClient, type CliClientOptions, resolveCliExecutable } from "./cli-client";
import { CliSessionPort, type CliSessionPortOptions } from "./cli-session-port";
import { codexRuntimeAdapter, codexTurnAdapter } from "./codex-engine";

type EngineClientOptions = Omit<CliClientOptions, "executable" | "stateDir"> & {
	/** Overrides the configured or auto-resolved executable. */
	readonly executable?: string;
};

/** Builds the runtime client of a CLI engine and creates its state directory. */
export async function createCliClient(
	engine: CliEngine,
	config: GatewayConfig,
	options: EngineClientOptions,
): Promise<CliClient> {
	const section = config[engine];
	const stateDir = section?.stateDir ?? homeLayout(config.home).cliStateDir(engine);
	await mkdir(stateDir, { recursive: true, mode: 0o700 });
	const executable = options.executable ?? resolveCliExecutable(engine, section?.executable);
	const client = { ...options, executable, stateDir };
	switch (engine) {
		case "agy":
			return new AgyClient({ ...client, serverMode: config.agy?.serverMode });
		case "claude":
			return new CliClient(client, claudeRuntimeAdapter);
		case "codex":
			return new CliClient(client, codexRuntimeAdapter);
	}
}

/** Builds the session transport of a CLI engine over the client `createCliClient` returned for it. */
export function createCliSessionPort(
	engine: CliEngine,
	config: GatewayConfig,
	options: Omit<CliSessionPortOptions, "adapter" | "addDirs">,
): CliSessionPort {
	switch (engine) {
		case "agy": {
			const { client } = options;
			if (!(client instanceof AgyClient)) throw new Error("agy session port requires an agy client");
			return new AgySessionPort({ ...options, client, config: config.agy ?? {} });
		}
		case "claude":
			return new CliSessionPort({
				...options,
				adapter: claudeTurnAdapter(config.claude ?? {}),
				addDirs: config.claude?.addDirs,
			});
		case "codex":
			return new CliSessionPort({
				...options,
				adapter: codexTurnAdapter(config.codex ?? {}),
			});
	}
}
