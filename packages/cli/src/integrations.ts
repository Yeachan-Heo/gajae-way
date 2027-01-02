import { SetupError } from "./setup";

/**
 * Built-in tool integrations. Each one is an official CLI that owns its own
 * login and credential storage: gajaeway installs it, starts its login, and
 * checks the result, but never reads or copies a token.
 */
export const INTEGRATIONS = ["github", "google"] as const;
export type Integration = (typeof INTEGRATIONS)[number];
export type IntegrationState = "connected" | "not_connected" | "not_installed" | "unverified";

export const INTEGRATION_USAGE =
	"usage: gajaeway connect status|github|google [--services gmail,calendar,...] [--readonly]";

const DEFAULT_GOOGLE_SERVICES = "gmail,calendar,drive,docs,sheets,tasks";

export interface CommandResult {
	readonly exitCode: number;
	readonly stdout: string;
}

export interface IntegrationDeps {
	readonly env?: NodeJS.ProcessEnv;
	readonly log?: (line: string) => void;
	/** Resolves an executable on PATH. */
	readonly which?: (command: string) => string | null;
	/** Runs a non-interactive probe and captures its stdout. */
	readonly capture?: (command: readonly string[]) => Promise<CommandResult>;
	/** Runs an install or login attached to the operator's terminal. */
	readonly interactive?: (command: readonly string[]) => Promise<number>;
}

interface IntegrationSpec {
	readonly label: string;
	readonly executable: string;
	readonly installers: readonly (readonly string[])[];
	readonly installUrl: string;
	readonly statusCommand: readonly string[];
	readonly readState: (result: CommandResult) => IntegrationState;
}

function jsonObject(result: CommandResult): Record<string, unknown> | undefined {
	if (result.exitCode !== 0) return undefined;
	try {
		const parsed: unknown = JSON.parse(result.stdout);
		return parsed !== null && typeof parsed === "object" ? (parsed as Record<string, unknown>) : undefined;
	} catch {
		return undefined;
	}
}

/** The plain `gh auth status` calls a token invalid when offline; only the JSON error tells them apart. */
function githubState(result: CommandResult): IntegrationState {
	const hosts = jsonObject(result)?.hosts as
		| Record<string, { active?: boolean; state?: string; error?: string }[]>
		| undefined;
	if (!hosts) return "unverified";
	const account = hosts["github.com"]?.find((entry) => entry.active);
	if (!account) return "not_connected";
	if (account.state === "success") return "connected";
	return /HTTP 401|bad credentials/i.test(account.error ?? "") ? "not_connected" : "unverified";
}

/**
 * `gws auth status` exits 0 even when signed out, and its `auth_method` only says a credential
 * file exists. A saved login that is unreadable, has no refresh token or is rejected by Google
 * needs a new login; `token_valid` is absent when Google could not be reached.
 */
function googleState(result: CommandResult): IntegrationState {
	const status = jsonObject(result);
	if (typeof status?.auth_method !== "string") return "unverified";
	if (status.auth_method === "none") return "not_connected";
	const unusable = ["encryption_valid", "credentials_readable", "has_refresh_token", "token_valid"];
	if (unusable.some((field) => status[field] === false)) return "not_connected";
	return status.token_valid === true ? "connected" : "unverified";
}

const SPECS: Record<Integration, IntegrationSpec> = {
	github: {
		label: "GitHub",
		executable: "gh",
		installers: [["brew", "install", "gh"]],
		installUrl: "https://cli.github.com",
		statusCommand: ["gh", "auth", "status", "--active", "--hostname", "github.com", "--json", "hosts"],
		readState: githubState,
	},
	google: {
		label: "Google Workspace",
		executable: "gws",
		installers: [
			["brew", "install", "googleworkspace-cli"],
			["npm", "install", "-g", "@googleworkspace/cli"],
		],
		installUrl: "https://github.com/googleworkspace/cli",
		statusCommand: ["gws", "auth", "status"],
		readState: googleState,
	},
};

function unverifiedHint(spec: IntegrationSpec): string {
	return `check the network and that ${spec.executable} is up to date`;
}

export function isIntegrationTarget(value: string | undefined): boolean {
	return value === "status" || (INTEGRATIONS as readonly string[]).includes(value ?? "");
}

export interface ParsedIntegrationArgs {
	readonly target: Integration | "status";
	readonly services: string;
	readonly readonly: boolean;
}

export function parseIntegrationArgs(args: readonly string[]): ParsedIntegrationArgs {
	const [target, ...rest] = args;
	if (!isIntegrationTarget(target)) throw new SetupError(INTEGRATION_USAGE);
	let services = DEFAULT_GOOGLE_SERVICES;
	let readonly = false;
	for (let i = 0; i < rest.length; i++) {
		const flag = rest[i];
		if (target === "google" && flag === "--readonly") readonly = true;
		else if (target === "google" && flag === "--services") {
			const value = rest[++i]?.trim();
			if (!value || !/^[a-z-]+(?:,[a-z-]+)*$/.test(value) || value.startsWith("-")) {
				throw new SetupError(`--services expects a comma-separated list\n${INTEGRATION_USAGE}`);
			}
			services = value;
		} else throw new SetupError(`unknown option: ${flag?.split("=")[0]}\n${INTEGRATION_USAGE}`);
	}
	return { target: target as ParsedIntegrationArgs["target"], services, readonly };
}

export async function runIntegration(args: readonly string[], deps: IntegrationDeps = {}): Promise<void> {
	const parsed = parseIntegrationArgs(args);
	const env = deps.env ?? process.env;
	const log = deps.log ?? ((line: string) => console.log(line));
	const which = deps.which ?? ((command: string) => Bun.which(command, { PATH: env.PATH ?? "" }));
	const capture =
		deps.capture ??
		(async (command: readonly string[]) => {
			const child = Bun.spawn([...command], { env, stdin: "ignore", stdout: "pipe", stderr: "ignore" });
			const [stdout, exitCode] = await Promise.all([new Response(child.stdout).text(), child.exited]);
			return { exitCode, stdout };
		});
	const interactive =
		deps.interactive ??
		((command: readonly string[]) =>
			Bun.spawn([...command], { env, stdin: "inherit", stdout: "inherit", stderr: "inherit" }).exited);

	const stateOf = async (spec: IntegrationSpec): Promise<IntegrationState> => {
		if (!which(spec.executable)) return "not_installed";
		return spec.readState(await capture(spec.statusCommand));
	};
	const run = async (command: readonly string[]): Promise<void> => {
		log(`$ ${command.join(" ")}`);
		const exitCode = await interactive(command);
		if (exitCode !== 0) throw new SetupError(`${command.join(" ")} exited with status ${exitCode}`);
	};

	if (parsed.target === "status") {
		const states = await Promise.all(INTEGRATIONS.map((name) => stateOf(SPECS[name])));
		INTEGRATIONS.forEach((name, index) => {
			const state = states[index] as IntegrationState;
			if (state === "connected") log(`${name}: connected`);
			else if (state === "unverified") log(`${name}: unverified (${unverifiedHint(SPECS[name])})`);
			else log(`${name}: ${state} (run: gajaeway connect ${name})`);
		});
		return;
	}

	const spec = SPECS[parsed.target];
	if (!which(spec.executable)) {
		const installer = spec.installers.find(([manager]) => manager !== undefined && which(manager));
		if (!installer) {
			throw new SetupError(
				`${spec.executable} is not installed. Install it from ${spec.installUrl}, then rerun: gajaeway connect ${parsed.target}`,
			);
		}
		await run(installer);
		if (!which(spec.executable)) {
			throw new SetupError(`${spec.executable} was installed but is not on PATH; open a new shell and rerun`);
		}
	}

	// An explicit scope request must reach the login even when an account is already connected.
	const changesScopes = args.length > 1;
	const before = await stateOf(spec);
	if (before === "unverified") throw new SetupError(`could not verify ${spec.label}: ${unverifiedHint(spec)}`);
	if (!changesScopes && before === "connected") {
		log(`${spec.label} is already connected.`);
		return;
	}

	if (parsed.target === "github") {
		await run(["gh", "auth", "login", "--hostname", "github.com", "--git-protocol", "https", "--web"]);
	} else {
		const hasClient =
			jsonObject(await capture(spec.statusCommand))?.client_config_exists === true ||
			Boolean(env.GOOGLE_WORKSPACE_CLI_CLIENT_ID?.trim() && env.GOOGLE_WORKSPACE_CLI_CLIENT_SECRET?.trim());
		if (!hasClient) {
			if (!which("gcloud")) {
				throw new SetupError(
					"Google Workspace needs an OAuth client once. Install gcloud (https://cloud.google.com/sdk/docs/install) and rerun, " +
						"or set GOOGLE_WORKSPACE_CLI_CLIENT_ID and GOOGLE_WORKSPACE_CLI_CLIENT_SECRET for a Desktop OAuth client.",
				);
			}
			await run(["gws", "auth", "setup"]);
		}
		await run(["gws", "auth", "login", "--services", parsed.services, ...(parsed.readonly ? ["--readonly"] : [])]);
	}

	if ((await stateOf(spec)) !== "connected") {
		throw new SetupError(`${spec.label} login finished, but ${spec.executable} still reports no connected account`);
	}
	log(`✓ Connected ${spec.label}`);
}
