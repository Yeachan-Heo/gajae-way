import { readFile } from "node:fs/promises";
import { basename } from "node:path";

/** `gajaeway memory` subcommands served by the provenance-scoped record store. */
export const RECORD_SUBCOMMANDS: ReadonlySet<string> = new Set([
	"query",
	"ingest",
	"grants",
	"approve",
	"deny",
	"revoke",
	"retract",
]);

async function ownerToken(usage: string): Promise<string> {
	const file = process.env.GAJAEWAY_MEMORY_OWNER_TOKEN_FILE;
	if (!file) throw new Error(`${usage} (owner commands need GAJAEWAY_MEMORY_OWNER_TOKEN_FILE)`);
	return (await readFile(file, "utf8")).trim();
}

async function readStdin(): Promise<string> {
	const chunks: Buffer[] = [];
	for await (const chunk of process.stdin) chunks.push(Buffer.from(chunk));
	return Buffer.concat(chunks).toString("utf8");
}

function flags(args: readonly string[], known: readonly string[], usage: string) {
	const values = new Map<string, string>();
	const positional: string[] = [];
	for (let index = 0; index < args.length; index++) {
		const arg = args[index] as string;
		if (!arg.startsWith("--")) {
			positional.push(arg);
			continue;
		}
		const name = arg.slice(2);
		const value = args[index + 1];
		if (!known.includes(name) || value === undefined) throw new Error(`${usage} (bad argument: ${arg})`);
		values.set(name, value);
		index++;
	}
	return { values, positional };
}

/**
 * Builds the gateway request for a record subcommand. A query sends only the
 * turn token (or, from the owner's own terminal, the owner credential): the
 * gateway derives who the answer is for and ignores anything else.
 */
export async function memoryRecordRequest(
	rest: readonly string[],
	usage: string,
): Promise<readonly [string, Record<string, unknown>]> {
	const [command = "", ...args] = rest;
	switch (command) {
		case "query": {
			const { values, positional } = flags(args, ["turn-token", "limit"], usage);
			const query = positional.join(" ");
			const turnToken = values.get("turn-token");
			const params: Record<string, unknown> = { query };
			if (turnToken) params.turnToken = turnToken;
			else if (process.env.GAJAEWAY_MEMORY_OWNER_TOKEN_FILE) params.ownerToken = await ownerToken(usage);
			if (values.has("limit")) params.limit = Number(values.get("limit"));
			return ["memory.query", params];
		}
		case "ingest": {
			const { values, positional } = flags(
				args,
				["source", "session", "tool", "project", "share", "file", "owner-name", "ttl-days", "share-with"],
				usage,
			);
			if (positional.length > 0) throw new Error(`${usage} (unexpected argument: ${positional[0]})`);
			if (values.get("source") !== "local") throw new Error(`${usage} (ingest requires --source local)`);
			const sessionId = values.get("session");
			if (!sessionId) throw new Error(`${usage} (ingest requires --session)`);
			const file = values.get("file");
			const summary = file && file !== "-" ? await readFile(file, "utf8") : await readStdin();
			const params: Record<string, unknown> = {
				ownerToken: await ownerToken(usage),
				summary,
				sessionId,
				share: values.get("share") ?? "none",
				refs: file && file !== "-" ? [`file:${basename(file)}`] : [],
			};
			for (const [flag, key] of [
				["tool", "tool"],
				["project", "project"],
				["owner-name", "ownerName"],
				["share-with", "shareWith"],
			] as const) {
				const value = values.get(flag);
				if (value) params[key] = value;
			}
			if (values.has("ttl-days")) params.ttlDays = Number(values.get("ttl-days"));
			return ["memory.ingest", params];
		}
		case "grants":
			if (args.length > 0) throw new Error(`${usage} (grants takes no arguments)`);
			return ["memory.grants", { ownerToken: await ownerToken(usage) }];
		case "approve":
		case "deny": {
			const { values, positional } = flags(args, ["ttl-days"], usage);
			const [requestId] = positional;
			if (!requestId || positional.length > 1) throw new Error(`${usage} (${command} requires one requestId)`);
			return [
				"memory.decide",
				{
					ownerToken: await ownerToken(usage),
					requestId,
					decision: command === "approve" ? "approve" : "deny",
					...(values.has("ttl-days") ? { ttlDays: Number(values.get("ttl-days")) } : {}),
				},
			];
		}
		case "revoke":
		case "retract": {
			const [id] = args;
			if (!id || args.length > 1) throw new Error(`${usage} (${command} requires one id)`);
			return command === "revoke"
				? ["memory.revoke", { ownerToken: await ownerToken(usage), grantId: id }]
				: ["memory.retract", { ownerToken: await ownerToken(usage), recordId: id }];
		}
		default:
			throw new Error(usage);
	}
}
