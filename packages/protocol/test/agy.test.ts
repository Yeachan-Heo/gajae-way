import { describe, expect, test } from "bun:test";
import { checkAgyVersion, MIN_AGY_VERSION, parseAgyVersion } from "../src/agy";

describe("agy version validation", () => {
	test("accepts supported AGY-specific version responses", () => {
		expect(parseAgyVersion("agy 1.6.1\n")).toBe("1.6.1");
		expect(parseAgyVersion("agy version 1.6.0-beta")).toBe("1.6.0-beta");
		expect(parseAgyVersion("agy version 1.6.0-beta.2+build.7")).toBe("1.6.0-beta.2+build.7");
		expect(parseAgyVersion("Antigravity CLI version 1.6.2")).toBe("1.6.2");
		expect(checkAgyVersion(0, "agy version 1.6.0\n", "")).toEqual({ ok: true, version: "1.6.0" });
	});

	test("rejects unrelated executables and bare semver responses", () => {
		for (const output of [
			"1.6.1\n",
			"git version 2.99.0\n",
			"bun 1.99.0\n",
			"not-agy 9.9.9\n",
			"tool agy 1.6.1\n",
			"",
		]) {
			expect(parseAgyVersion(output)).toBeUndefined();
			expect(checkAgyVersion(0, output, "")).toEqual({ ok: false, error: "invalid version response" });
		}
	});

	test("rejects non-zero exits and versions below the minimum", () => {
		expect(checkAgyVersion(1, "agy 9.9.9\n", "")).toEqual({ ok: false, error: "invalid version response" });
		expect(checkAgyVersion(0, "agy 1.5.9\n", "")).toEqual({
			ok: false,
			error: `requires agy >= ${MIN_AGY_VERSION}, found 1.5.9`,
		});
		expect(parseAgyVersion("agy 1.6.0-beta\n")).toBe("1.6.0-beta");
		expect(checkAgyVersion(0, "agy 1.6.0-beta\n", "").ok).toBe(false);
	});
});
