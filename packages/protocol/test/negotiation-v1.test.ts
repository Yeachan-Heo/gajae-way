import { describe, expect, test } from "bun:test";
import {
	CAPABILITIES,
	decodeFrame,
	type MonitorUpdateParams,
	negotiate,
	PROFILE_VERSION,
	SUPPORTED_PROFILE_VERSIONS,
} from "../src/index";
import priorClientHello from "./fixtures/prior-client-hello-0.1.json";

/**
 * v1 freeze contract (P5, plan ARCH-006): frozen prior-release client
 * fixtures must keep negotiating against every later gateway, and a client
 * from the future must be rejected typed, never silently served.
 */
describe("profile v1 freeze", () => {
	test("current profile is 1.0 and 0.1 remains served", () => {
		expect(PROFILE_VERSION).toBe("1.0");
		expect(SUPPORTED_PROFILE_VERSIONS).toContain("0.1");
		expect(SUPPORTED_PROFILE_VERSIONS).toContain("1.0");
	});

	test("frozen 0.1 client fixture negotiates 0.1 (N vs N+1 gateway)", () => {
		const frame = decodeFrame(JSON.stringify(priorClientHello));
		expect(frame.type).toBe("hello");
		const result = negotiate((frame as { payload: { supportedVersions: string[] } }).payload);
		expect(result.ok).toBe(true);
		if (result.ok) expect(result.negotiated.profileVersion).toBe("0.1");
	});

	test("future-only client rejects typed with the supported range", () => {
		const result = negotiate({ supportedVersions: ["2.0"] });
		expect(result.ok).toBe(false);
		if (!result.ok) {
			expect(result.code).toBe("incompatible_profile_version");
			expect(result.supportedVersions).toEqual(SUPPORTED_PROFILE_VERSIONS);
		}
	});

	test("mixed-range client negotiates the highest mutual version", () => {
		const result = negotiate({ supportedVersions: ["0.1", "1.0"] });
		expect(result.ok).toBe(true);
		if (result.ok) expect(result.negotiated.profileVersion).toBe("1.0");
	});

	test("v1 capabilities no longer advertise instability", () => {
		expect(CAPABILITIES as readonly string[]).not.toContain("unstable");
	});

	test("work.retire preservation is advertised and fenced by negotiation", () => {
		expect(CAPABILITIES as readonly string[]).toContain("work.retire.preserve");
		const accepted = negotiate({
			supportedVersions: [PROFILE_VERSION],
			requiredCapabilities: ["work.retire.preserve"],
		});
		expect(accepted.ok).toBe(true);
		if (accepted.ok) expect(accepted.negotiated.capabilities).toContain("work.retire.preserve");
		const rejected = negotiate(
			{ supportedVersions: [PROFILE_VERSION], requiredCapabilities: ["work.retire.preserve"] },
			SUPPORTED_PROFILE_VERSIONS,
			["gateway.core", "chat.loopback"],
		);
		expect(rejected.ok).toBe(false);
		if (!rejected.ok) {
			expect(rejected.code).toBe("missing_required_capability");
			expect(rejected.detail).toContain("work.retire.preserve");
		}
	});

	test("monitor.update contract leaves immutable canonicalRepository out of writable fields", () => {
		type UpdateHasCanonicalRepository = "canonicalRepository" extends keyof MonitorUpdateParams ? true : false;
		const writableCanonicalRepository: UpdateHasCanonicalRepository = false;
		expect(writableCanonicalRepository).toBe(false);
	});

	test("monitor canonical repository identity is advertised and fenced by negotiation", () => {
		expect(CAPABILITIES as readonly string[]).toContain("monitor.canonical-repository");
		const accepted = negotiate({
			supportedVersions: [PROFILE_VERSION],
			requiredCapabilities: ["monitor.canonical-repository"],
		});
		expect(accepted.ok).toBe(true);
		if (accepted.ok) expect(accepted.negotiated.capabilities).toContain("monitor.canonical-repository");
		const rejected = negotiate(
			{ supportedVersions: [PROFILE_VERSION], requiredCapabilities: ["monitor.canonical-repository"] },
			SUPPORTED_PROFILE_VERSIONS,
			["gateway.core", "chat.loopback"],
		);
		expect(rejected.ok).toBe(false);
		if (!rejected.ok) {
			expect(rejected.code).toBe("missing_required_capability");
			expect(rejected.detail).toContain("monitor.canonical-repository");
		}
	});

	test("monitor pre-author check is advertised and fenced by negotiation", () => {
		expect(CAPABILITIES as readonly string[]).toContain("monitor.pre-author-check");
		const accepted = negotiate({
			supportedVersions: [PROFILE_VERSION],
			requiredCapabilities: ["monitor.pre-author-check"],
		});
		expect(accepted.ok).toBe(true);
		if (accepted.ok) expect(accepted.negotiated.capabilities).toContain("monitor.pre-author-check");
		const rejected = negotiate(
			{ supportedVersions: [PROFILE_VERSION], requiredCapabilities: ["monitor.pre-author-check"] },
			SUPPORTED_PROFILE_VERSIONS,
			["gateway.core", "chat.loopback"],
		);
		expect(rejected.ok).toBe(false);
		if (!rejected.ok) {
			expect(rejected.code).toBe("missing_required_capability");
			expect(rejected.detail).toContain("monitor.pre-author-check");
		}
	});
});
