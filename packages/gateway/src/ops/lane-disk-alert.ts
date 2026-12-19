import { randomUUID } from "node:crypto";
import { type ChatMessagePayload, type OriginRef, originKey as originKeyOf } from "@gajae-gateway/protocol";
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
	if (!disk) return undefined;
	const core = database.core;
	if (!disk.lowFreeDisk) {
		if (core.metaGet(LANE_DISK_LOW_INCIDENT_KEY) !== undefined) core.metaDelete(LANE_DISK_LOW_INCIDENT_KEY);
		return undefined;
	}
	if (core.metaGet(LANE_DISK_LOW_INCIDENT_KEY) !== undefined) return undefined;
	const detail = `path=${disk.path} free_bytes=${disk.filesystemFreeBytes ?? "unknown"} filesystem_bytes=${disk.filesystemTotalBytes ?? "unknown"} lane_bytes=${disk.totalBytes ?? "unknown"} reclaimable_bytes=${disk.reclaimableBytes ?? "unknown"}`;
	options.log?.(`lane_disk_low ${detail}`);
	const deliveryId = `lane-disk-low:${randomUUID()}`;
	const text = `[operator alert] low or unavailable free disk for work lanes: ${detail}`;
	const at = (options.now ?? (() => new Date()))().toISOString();
	let payload: ChatMessagePayload | undefined;
	database.transaction((tx) => {
		core.metaSet(LANE_DISK_LOW_INCIDENT_KEY, JSON.stringify({ deliveryId, alertedAt: at }));
		if (!options.owner) return;
		const candidate = buildDeliveryPayload(deliveryId, options.owner, text, deliveryId);
		if (!candidate) return;
		database.outbox.create(tx, {
			deliveryId,
			turnId: deliveryId,
			originKey: originKeyOf(options.owner),
			payloadJson: JSON.stringify(candidate),
		});
		payload = candidate;
	});
	return payload;
}
