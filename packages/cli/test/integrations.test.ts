import { describe, expect, test } from "bun:test";
import { type IntegrationDeps, parseIntegrationArgs, runIntegration } from "../src/integrations";

function fake(options: {
	installed: string[];
	ghConnected?: boolean;
	ghError?: string;
	gwsMethod?: string;
	/** Validity fields `gws auth status` reports for the saved login; a working login replaces them. */
	gwsSaved?: Record<string, unknown>;
	gwsClient?: boolean;
	loginWorks?: boolean;
	failCommand?: string;
	env?: NodeJS.ProcessEnv;
}) {
	const installed = new Set(options.installed);
	const commands: string[] = [];
	const logs: string[] = [];
	let ghConnected = options.ghConnected ?? false;
	let gwsMethod = options.gwsMethod ?? "none";
	let gwsSaved = options.gwsSaved ?? (gwsMethod === "none" ? {} : { encryption_valid: true, token_valid: true });
	const ghHosts = () => {
		if (ghConnected) return { "github.com": [{ active: true, state: "success" }] };
		return options.ghError ? { "github.com": [{ active: true, state: "error", error: options.ghError }] } : {};
	};
	const deps: IntegrationDeps = {
		env: options.env ?? {},
		log: (line) => logs.push(line),
		which: (command) => (installed.has(command) ? `/bin/${command}` : null),
		capture: async ([command]) =>
			command === "gh"
				? { exitCode: 0, stdout: JSON.stringify({ hosts: ghHosts() }) }
				: {
						exitCode: 0,
						stdout: JSON.stringify({
							auth_method: gwsMethod,
							client_config_exists: options.gwsClient ?? false,
							...gwsSaved,
						}),
					},
		interactive: async (command) => {
			const line = command.join(" ");
			commands.push(line);
			if (options.failCommand && line.startsWith(options.failCommand)) return 1;
			if (line === "brew install gh") installed.add("gh");
			if (line.startsWith("npm install -g @googleworkspace/cli")) installed.add("gws");
			if (options.loginWorks !== false) {
				if (line.startsWith("gh auth login")) ghConnected = true;
				if (line.startsWith("gws auth login")) {
					gwsMethod = "oauth2";
					gwsSaved = { encryption_valid: true, token_valid: true };
				}
			}
			return 0;
		},
	};
	return { deps, commands, logs };
}

const GOOGLE_LOGIN = "gws auth login --services gmail,calendar,drive,docs,sheets,tasks";

describe("built-in integrations", () => {
	test("status separates missing, signed-out and connected CLIs without changing anything", async () => {
		const signedOut = fake({ installed: ["gws"] });
		await runIntegration(["status"], signedOut.deps);
		expect(signedOut.logs).toEqual([
			"github: not_installed (run: gajaeway connect github)",
			"google: not_connected (run: gajaeway connect google)",
		]);
		const connected = fake({ installed: ["gh", "gws"], ghConnected: true, gwsMethod: "oauth2" });
		await runIntegration(["status"], connected.deps);
		expect(connected.logs).toEqual(["github: connected", "google: connected"]);
		expect([...signedOut.commands, ...connected.commands]).toEqual([]);
	});

	test("github installs gh and then signs in", async () => {
		const run = fake({ installed: ["brew"] });
		await runIntegration(["github"], run.deps);
		expect(run.commands).toEqual(["brew install gh", "gh auth login --hostname github.com --git-protocol https --web"]);
		expect(run.logs.at(-1)).toBe("✓ Connected GitHub");
	});

	test("an existing connection is left alone", async () => {
		const run = fake({ installed: ["gh"], ghConnected: true });
		await runIntegration(["github"], run.deps);
		expect(run.commands).toEqual([]);
	});

	test("a network failure is unverified and never starts a login; a rejected token does", async () => {
		const offline = fake({ installed: ["gh"], ghError: "dial tcp: connect: network is unreachable" });
		await runIntegration(["status"], offline.deps);
		expect(offline.logs[0]).toStartWith("github: unverified");
		await expect(runIntegration(["github"], offline.deps)).rejects.toThrow("could not verify GitHub");
		expect(offline.commands).toEqual([]);

		const rejected = fake({ installed: ["gh"], ghError: "HTTP 401: Bad credentials" });
		await runIntegration(["github"], rejected.deps);
		expect(rejected.commands).toHaveLength(1);
	});

	test("google creates an OAuth client only when none is configured", async () => {
		const fresh = fake({ installed: ["npm", "gcloud"] });
		await runIntegration(["google"], fresh.deps);
		expect(fresh.commands).toEqual(["npm install -g @googleworkspace/cli", "gws auth setup", GOOGLE_LOGIN]);

		const saved = fake({ installed: ["gws"], gwsClient: true });
		await runIntegration(["google"], saved.deps);
		expect(saved.commands).toEqual([GOOGLE_LOGIN]);

		const fromEnv = fake({
			installed: ["gws"],
			env: { GOOGLE_WORKSPACE_CLI_CLIENT_ID: "id", GOOGLE_WORKSPACE_CLI_CLIENT_SECRET: "secret" },
		});
		await runIntegration(["google"], fromEnv.deps);
		expect(fromEnv.commands).toEqual([GOOGLE_LOGIN]);
	});

	test.each([
		["cannot be decrypted", { encryption_valid: false }],
		["cannot be read", { credentials_readable: false }],
		["has no refresh token", { encryption_valid: true, has_refresh_token: false }],
		["was revoked", { encryption_valid: true, has_refresh_token: true, token_valid: false }],
	])("a saved google login that %s is not connected and signs in again", async (_reason, gwsSaved) => {
		const run = fake({ installed: ["gws"], gwsMethod: "oauth2", gwsClient: true, gwsSaved });
		await runIntegration(["status"], run.deps);
		expect(run.logs[1]).toBe("google: not_connected (run: gajaeway connect google)");
		await runIntegration(["google"], run.deps);
		expect(run.commands).toEqual([GOOGLE_LOGIN]);
		expect(run.logs.at(-1)).toBe("✓ Connected Google Workspace");
	});

	test("a google token that could not be checked is unverified and never starts a login", async () => {
		const offline = fake({
			installed: ["gws"],
			gwsMethod: "oauth2",
			gwsClient: true,
			gwsSaved: { encryption_valid: true, has_refresh_token: true },
		});
		await runIntegration(["status"], offline.deps);
		expect(offline.logs[1]).toStartWith("google: unverified");
		await expect(runIntegration(["google"], offline.deps)).rejects.toThrow("could not verify Google Workspace");
		expect(offline.commands).toEqual([]);
	});

	test("an explicit scope request signs in again", async () => {
		const run = fake({ installed: ["gws"], gwsMethod: "oauth2", gwsClient: true });
		await runIntegration(["google", "--services", "gmail,drive", "--readonly"], run.deps);
		expect(run.commands).toEqual(["gws auth login --services gmail,drive --readonly"]);
	});

	test("missing prerequisites, failed commands and unverified logins are errors", async () => {
		await expect(runIntegration(["github"], fake({ installed: [] }).deps)).rejects.toThrow("https://cli.github.com");
		await expect(runIntegration(["google"], fake({ installed: ["gws"] }).deps)).rejects.toThrow("gcloud");
		await expect(
			runIntegration(["github"], fake({ installed: ["gh"], failCommand: "gh auth login" }).deps),
		).rejects.toThrow("exited with status 1");
		await expect(runIntegration(["github"], fake({ installed: ["gh"], loginWorks: false }).deps)).rejects.toThrow(
			"no connected account",
		);
	});

	test("rejects flags that do not apply", () => {
		expect(() => parseIntegrationArgs(["github", "--readonly"])).toThrow("unknown option: --readonly");
		expect(() => parseIntegrationArgs(["google", "--services", "--readonly"])).toThrow("comma-separated");
		expect(() => parseIntegrationArgs(["status", "extra"])).toThrow("unknown option");
	});
});
