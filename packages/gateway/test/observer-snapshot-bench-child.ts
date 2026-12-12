// Synthetic cold CLI fixture, not GJC: reads the same entire index for list and
// exact inspect. The benchmark measures real child resource usage but makes no
// claim about GJC startup cost, provider latency, or broker CPU.
import { readFile } from "node:fs/promises";

const [path, command, sessionId] = process.argv.slice(2);
if (!path) throw new Error("index required");
const sessions = JSON.parse(await readFile(path, "utf8")) as Array<{ sessionId: string }>;
const result =
	command === "list"
		? { version: 2, source: "broker", scope: "all", indexSeq: sessions.length, sessions, warnings: [] }
		: { session: sessions.find((row) => row.sessionId === sessionId) };
process.stdout.write(JSON.stringify({ ok: true, result }));
