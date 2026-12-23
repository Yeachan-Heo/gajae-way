import { randomUUID } from "node:crypto";
import {
	type ChatMessagePayload,
	isChatPlatform,
	type OriginRef,
	originKey as originKeyOf,
} from "@gajae-gateway/protocol";
import { buildDeliveryPayload } from "../delivery/delivery";
import type { LaneDiskSnapshot } from "../orchestrator/lane-governor";
import type { Store } from "../store";

const LANE_DISK_LOW_INCIDENT_KEY = "lane_disk_low_incident";

export type LaneDiskAlertSnapshot = Pick<
	LaneDiskSnapshot,
	"path" | "totalBytes" | "reclaimableBytes" | "filesystemFreeBytes" | "filesystemTotalBytes" | "lowFreeDisk"
>;

/**
 * One owner alert per active low-disk incident, durable across restarts.
 * The incident latch is persisted in meta and cleared only after a healthy
 * observation, so a still-low disk after a gateway restart does not page the
 * owner again while a new incident after recovery does.
 */
export function reconcileLaneDiskAlert(options: {
	readonly database: Store;
	readonly disk: LaneDiskAlertSnapshot | null;
	readonly owner: OriginRef | undefined;
	readonly log?: (line: string) => void;
	readonly now?: () => Date;
}): ChatMessagePayload | undefined {
	const { database, disk } = options;
	// Chat adapters reject origins for non-chat platforms (loopback, monitor,
	// work); latching one as alerted would suppress delivery after the owner
	// target is corrected during the same incident.
	const owner = options.owner !== undefined && isChatPlatform(options.owner.platform) ? options.owner : undefined;
	if (!disk) return undefined;
	const core = database.core;
	if (!disk.lowFreeDisk) {
		if (core.metaGet(LANE_DISK_LOW_INCIDENT_KEY) !== undefined) core.metaDelete(LANE_DISK_LOW_INCIDENT_KEY);
		return undefined;
	}
	const raw = core.metaGet(LANE_DISK_LOW_INCIDENT_KEY);
	let incident: { deliveryId?: string; detectedAt?: string; alertedAt?: string; pending?: boolean } | undefined;
	if (raw !== undefined) {
		try {
			const parsed = JSON.parse(raw) as unknown;
			if (parsed && typeof parsed === "object" && !Array.isArray(parsed))
				incident = parsed as { deliveryId?: string; detectedAt?: string; alertedAt?: string; pending?: boolean };
		} catch {
			/* Corrupt latch metadata cannot suppress a fresh incident alert. */
		}
	}
	// An already-delivered incident stays silent until a healthy observation re-arms it.
	if (incident?.alertedAt !== undefined) return undefined;
	const metrics = `free_bytes=${disk.filesystemFreeBytes ?? "unknown"} filesystem_bytes=${disk.filesystemTotalBytes ?? "unknown"} lane_bytes=${disk.totalBytes ?? "unknown"} reclaimable_bytes=${disk.reclaimableBytes ?? "unknown"}`;
	if (incident === undefined) options.log?.(`lane_disk_low path=${disk.path} ${metrics}`);
	const at = (options.now ?? (() => new Date()))().toISOString();
	const deliveryId = incident?.deliveryId ?? `lane-disk-low:${randomUUID()}`;
	const detectedAt = incident?.detectedAt ?? at;
	// Chat alerts can reach a broader channel than the local operator log, so do
	// not expose the absolute lane path there; keep it in local diagnostics.
	const text = `[operator alert] low or unavailable free disk for work lanes: ${metrics}`;
	const candidate = owner ? buildDeliveryPayload(deliveryId, owner, text, deliveryId) : undefined;
	let payload: ChatMessagePayload | undefined;
	database.transaction((tx) => {
		if (!owner || !candidate) {
			// Keep an unrouted incident pending rather than latching it as alerted.
			if (incident?.pending !== true)
				core.metaSet(LANE_DISK_LOW_INCIDENT_KEY, JSON.stringify({ deliveryId, detectedAt, pending: true }));
			return;
		}
		database.outbox.create(tx, {
			deliveryId,
			turnId: deliveryId,
			originKey: originKeyOf(owner),
			payloadJson: JSON.stringify(candidate),
		});
		core.metaSet(LANE_DISK_LOW_INCIDENT_KEY, JSON.stringify({ deliveryId, detectedAt, alertedAt: at }));
		payload = candidate;
	});
	return payload;
}
