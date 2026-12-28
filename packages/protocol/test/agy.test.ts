import { describe, expect, test } from "bun:test";
import {
	checkAgyVersion,
	MIN_AGY_VERSION,
	parseAgyHelpIdentity,
	parseAgyVersion,
	parseAgyVersionResponse,
	verifyAgyExecutable,
} from "../src/agy";

const AGY_HELP = `Usage of agy:
  --input-format                  Input format for print mode (text, stream-json). stream-json reads one NDJSON message per line from stdin
  --output-format                 Output format for print mode (text, json, stream-json) (default text)
  --server                        Attach to a running shared CLI server (fail if none is running)

Available subcommands:
  acp             Start the Agent Client Protocol (ACP) stdio server
  server          Manage the shared local CLI server (start, status, stop, restart, run)
`;

describe("agy version validation", () => {
	test("accepts named and bare version responses", () => {
		expect(parseAgyVersion("agy 1.6.1\n")).toBe("1.6.1");
		expect(parseAgyVersion("agy version 1.6.0-beta")).toBe("1.6.0-beta");
		expect(parseAgyVersion("agy version 1.6.0-beta.2+build.7")).toBe("1.6.0-beta.2+build.7");
		expect(parseAgyVersion("Antigravity CLI version 1.6.2")).toBe("1.6.2");
		expect(parseAgyVersion("1.6.1\n")).toBe("1.6.1");
		expect(parseAgyVersion("v1.6.1\n")).toBe("1.6.1");
		expect(parseAgyVersion("0.0.0-test\n")).toBe("0.0.0-test");
		expect(parseAgyVersionResponse("agy 1.6.1\n")).toEqual({ version: "1.6.1", identity: "named" });
		expect(parseAgyVersionResponse("1.6.1\n")).toEqual({ version: "1.6.1", identity: "bare" });
		expect(checkAgyVersion(0, "agy version 1.6.0\n", "")).toEqual({ ok: true, version: "1.6.0" });
		expect(checkAgyVersion(0, "1.6.1\n", "")).toEqual({ ok: true, version: "1.6.1" });
	});

	test("rejects unrelated executables whose output mentions a high semver", () => {
		for (const output of ["git version 2.99.0\n", "bun 1.99.0\n", "not-agy 9.9.9\n", "tool agy 1.6.1\n", ""]) {
			expect(parseAgyVersion(output)).toBeUndefined();
			expect(checkAgyVersion(0, output, "")).toEqual({ ok: false, error: "invalid version response" });
		}
	});

	test("rejects non-zero exits and versions below the minimum", () => {
		expect(checkAgyVersion(1, "agy 9.9.9\n", "")).toEqual({ ok: false, error: "invalid version response" });
		expect(checkAgyVersion(1, "1.6.1\n", "")).toEqual({ ok: false, error: "invalid version response" });
		expect(checkAgyVersion(0, "agy 1.5.9\n", "")).toEqual({
			ok: false,
			error: `requires agy >= ${MIN_AGY_VERSION}, found 1.5.9`,
		});
		expect(checkAgyVersion(0, "1.5.9\n", "")).toEqual({
			ok: false,
			error: `requires agy >= ${MIN_AGY_VERSION}, found 1.5.9`,
		});
		expect(parseAgyVersion("agy 1.6.0-beta\n")).toBe("1.6.0-beta");
		expect(checkAgyVersion(0, "agy 1.6.0-beta\n", "").ok).toBe(false);
	});

	test("recognizes AGY help identity across invocation paths, not unrelated help", () => {
		expect(parseAgyHelpIdentity(AGY_HELP)).toBe(true);
		expect(parseAgyHelpIdentity(AGY_HELP.replace("Usage of agy:", "Usage of /usr/local/bin/agy:"))).toBe(true);
		expect(parseAgyHelpIdentity(AGY_HELP.replace("Usage of agy:", "Usage of C:\\tools\\agy.exe:"))).toBe(true);
		expect(parseAgyHelpIdentity("Usage: unrelated-tool\n  --version  print version\n")).toBe(false);
		expect(parseAgyHelpIdentity("Usage of agy:\n  --version  print version\n")).toBe(false);
	});
});

describe("verifyAgyExecutable", () => {
	const helpRunner = (version: { exitCode: number; stdout: string }, help: { exitCode: number; stdout: string }) => {
		const calls: string[] = [];
		return {
			calls,
			run: async (args: readonly string[]) => {
				calls.push(args.join(" "));
				if (args[0] === "--version")
					return { state: "answered" as const, exitCode: version.exitCode, stdout: version.stdout, stderr: "" };
				if (args[0] === "--help")
					return { state: "answered" as const, exitCode: help.exitCode, stdout: help.stdout, stderr: "" };
				return { state: "error" as const, detail: "unexpected argument" };
			},
		};
	};

	test("accepts a named version response without running the help probe", async () => {
		const { run, calls } = helpRunner({ exitCode: 0, stdout: "agy 1.6.1\n" }, { exitCode: 1, stdout: "" });
		expect(await verifyAgyExecutable(run, { timeoutMs: 1_000 })).toEqual({ ok: true, version: "1.6.1" });
		expect(calls).toEqual(["--version"]);
	});

	test("accepts a bare version only after AGY help confirms executable identity", async () => {
		const { run, calls } = helpRunner({ exitCode: 0, stdout: "1.6.1\n" }, { exitCode: 0, stdout: AGY_HELP });
		expect(await verifyAgyExecutable(run, { timeoutMs: 1_000 })).toEqual({ ok: true, version: "1.6.1" });
		expect(calls).toEqual(["--version", "--help"]);
	});

	test("rejects a bare version when help does not identify AGY", async () => {
		for (const help of [
			{ exitCode: 0, stdout: "Usage: unrelated-tool\n  --version  print version\n" },
			{ exitCode: 1, stdout: AGY_HELP },
			{ exitCode: 0, stdout: "" },
		]) {
			const { run } = helpRunner({ exitCode: 0, stdout: "1.6.1\n" }, help);
			expect(await verifyAgyExecutable(run, { timeoutMs: 1_000 })).toEqual({
				ok: false,
				reason: "identity-unconfirmed",
				probe: "--help",
				error: "invalid version response",
			});
		}
	});

	test("rejects unrelated output, old versions, and timed-out probes", async () => {
		const unrelated = helpRunner({ exitCode: 0, stdout: "git version 9.9.9\n" }, { exitCode: 0, stdout: AGY_HELP });
		expect(await verifyAgyExecutable(unrelated.run, { timeoutMs: 1_000 })).toEqual({
			ok: false,
			reason: "invalid-version",
			probe: "--version",
			error: "invalid version response",
		});
		const old = helpRunner({ exitCode: 0, stdout: "1.5.2\n" }, { exitCode: 0, stdout: AGY_HELP });
		expect(await verifyAgyExecutable(old.run, { timeoutMs: 1_000 })).toEqual({
			ok: false,
			reason: "below-minimum",
			probe: "--version",
			error: "requires agy >= 1.6.0, found 1.5.2",
			version: "1.5.2",
		});
		expect(await verifyAgyExecutable(async () => ({ state: "timeout" }), { timeoutMs: 1_000 })).toEqual({
			ok: false,
			reason: "timeout",
			probe: "--version",
			error: "agy --version timed out after 1000ms",
		});
	});
});
