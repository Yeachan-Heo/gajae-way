import { expect, test } from "bun:test";
import { listDarwinChildPids } from "../src/process-tree";

test.skipIf(process.platform !== "darwin")("libproc lists a live child and an empty child list on macOS", async () => {
	const child = Bun.spawn(["sleep", "30"], { stdin: "ignore", stdout: "ignore", stderr: "ignore", detached: true });
	try {
		expect(listDarwinChildPids(process.pid)).toContain(child.pid);
		expect(listDarwinChildPids(child.pid)).toEqual([]);
	} finally {
		child.kill("SIGKILL");
		await child.exited;
	}
});

test.skipIf(process.platform === "darwin")("libproc answers unknown, not empty, where it is unavailable", () => {
	expect(listDarwinChildPids(process.pid)).toBeUndefined();
});
