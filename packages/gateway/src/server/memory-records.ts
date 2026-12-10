import { type OriginRef, ProtocolError } from "@gajae-gateway/protocol";
import {
	audienceForTurn,
	loadOwnerAuth,
	principal,
	resolveAudience,
	resolveOwner,
	TurnAudienceRegistry,
} from "../memory/asker";
import { configuredRecordStore, type RecordStore, RecordStoreError, type ShareMode } from "../memory/records";

/**
 * Gateway surface of the provenance-scoped record store. Queries are answered
 * for the audience bound to a turn token the gateway minted for the turn's
 * verified trigger; owner operations require the owner credential. Any
 * asker/audience/owner field a caller sends is ignored.
 */

const turnAudiences = new TurnAudienceRegistry();

const SHARE_MODES: readonly ShareMode[] = ["none", "session", "project"];

function str(value: unknown): string | undefined {
	return typeof value === "string" && value !== "" ? value : undefined;
}

async function store(home: string): Promise<RecordStore> {
	const configured = await configuredRecordStore(home);
	if (!configured)
		throw new ProtocolError("verb_failed", "memory record store is not configured (GAJAEWAY_MEMORY_KEY_FILE)");
	return configured;
}

async function owner(params: Record<string, unknown>, home: string): Promise<string> {
	const verified = resolveOwner(params, await loadOwnerAuth(home));
	if (!verified) throw new ProtocolError("unauthorized", "owner credential required");
	return verified;
}

export async function handleMemoryRecordRequest(verb: string, rawParams: unknown, home: string): Promise<unknown> {
	const params = (rawParams ?? {}) as Record<string, unknown>;
	try {
		const records = await store(home);
		switch (verb) {
			case "memory.query": {
				const query = typeof params.query === "string" ? params.query : undefined;
				if (query === undefined) throw new ProtocolError("invalid_params", "memory query requires query");
				const audience = resolveAudience(params, turnAudiences, await loadOwnerAuth(home));
				const limit = typeof params.limit === "number" ? params.limit : 10;
				return await records.recall(audience, query, limit);
			}
			case "memory.ingest": {
				const summary = str(params.summary);
				const sessionId = str(params.sessionId);
				if (!summary || !sessionId) throw new ProtocolError("invalid_params", "ingest requires summary and sessionId");
				const share = (str(params.share) ?? "none") as ShareMode;
				if (!SHARE_MODES.includes(share))
					throw new ProtocolError("invalid_params", "share must be none|session|project");
				const result = await records.ingest({
					owner: await owner(params, home),
					summary,
					sessionId,
					share,
					...(str(params.ownerName) ? { ownerName: str(params.ownerName) } : {}),
					...(str(params.tool) ? { tool: str(params.tool) } : {}),
					...(str(params.project) ? { project: str(params.project) } : {}),
					...(str(params.shareWith) ? { shareWith: str(params.shareWith) } : {}),
					...(typeof params.ttlDays === "number" ? { ttlDays: params.ttlDays } : {}),
					...(Array.isArray(params.refs) ? { refs: params.refs.filter((ref) => typeof ref === "string") } : {}),
				});
				return { recordId: result.record.id, ...(result.grant ? { grantId: result.grant.id } : {}) };
			}
			case "memory.grants": {
				const by = await owner(params, home);
				return { grants: await records.grants(by), requests: await records.requests(by) };
			}
			case "memory.decide": {
				const by = await owner(params, home);
				const requestId = str(params.requestId);
				if (!requestId) throw new ProtocolError("invalid_params", "decide requires requestId");
				if (params.decision === "approve") {
					const grant = await records.approve(
						by,
						requestId,
						typeof params.ttlDays === "number" ? params.ttlDays : undefined,
					);
					return { grantId: grant.id, expiresAt: grant.expires_at };
				}
				if (params.decision === "deny") {
					await records.deny(by, requestId);
					return { denied: true };
				}
				throw new ProtocolError("invalid_params", "decision must be approve|deny");
			}
			case "memory.revoke": {
				const grantId = str(params.grantId);
				if (!grantId) throw new ProtocolError("invalid_params", "revoke requires grantId");
				await records.revoke(await owner(params, home), grantId);
				return { revoked: true };
			}
			case "memory.retract": {
				const recordId = str(params.recordId);
				if (!recordId) throw new ProtocolError("invalid_params", "retract requires recordId");
				await records.retract(await owner(params, home), recordId);
				return { retracted: true };
			}
			default:
				throw new ProtocolError("unknown_verb", `unknown memory record verb ${verb}`);
		}
	} catch (error) {
		if (error instanceof RecordStoreError)
			throw new ProtocolError(error.code === "not_owner" ? "unauthorized" : "invalid_params", error.message, {
				code: error.code,
			});
		throw error;
	}
}

/**
 * The per-turn line that hands the agent its query capability. Only emitted when
 * the record store is configured and the turn has a verified human trigger; the
 * token resolves to the audience derived here, never to anything the agent says.
 */
export async function memoryTurnTokenLine(
	home: string,
	input: { origin: OriginRef; authorId?: string; authorIsBot?: boolean; laneReport?: boolean },
): Promise<string> {
	if (!(await configuredRecordStore(home).catch(() => undefined))) return "";
	const audience = audienceForTurn(input);
	if (audience.kind === "none") return "";
	const token = turnAudiences.mint(audience);
	return `\n\n[Memory records for this message: \`gajaeway memory query --turn-token ${token} <query>\`. The token is bound to this message's sender and the readers of this conversation; results already exclude anything they may not see. status not_shared means matching memory exists that is not shared: say it is not shared, without guessing why. hint deliver_via_dm means the sender may see it privately: offer to answer in DM, never paste it here.]`;
}

/** Owner and participants stamped on a captured chat turn; empty when no verified human authored it. */
export function captureOwnerFields(
	origin: OriginRef,
	engagement: { authorId?: string; authorIsBot?: boolean; authorName?: string } | undefined,
): { owner?: string; ownerName?: string; participants?: string[] } {
	if (!engagement?.authorId || engagement.authorIsBot) return {};
	const owner = principal(origin.platform, engagement.authorId);
	if (!owner) return {};
	const peer = origin.kind === "dm" && origin.peerId ? principal(origin.platform, origin.peerId) : undefined;
	return {
		owner,
		...(engagement.authorName ? { ownerName: engagement.authorName } : {}),
		participants: [...new Set([owner, ...(peer ? [peer] : [])])],
	};
}
