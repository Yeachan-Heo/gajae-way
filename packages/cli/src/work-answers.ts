import type { WorkAnswersParams } from "@gajae-gateway/protocol";

export const WORK_ANSWERS_USAGE =
	"usage: gajaeway work answers list [--json] [--offset N] | resolve (--delivery ID | --text ANSWER) REQUEST_ID... [--json]";

export function parseWorkAnswersArgs(
	args: readonly string[],
	callerSessionId: string | undefined,
): { params: WorkAnswersParams; json: boolean } {
	if (!callerSessionId) throw new Error("work answers requires GJC_SESSION_ID of the requesting conversation");
	const [action, ...rest] = args;
	if (action !== "list" && action !== "resolve") throw new Error(WORK_ANSWERS_USAGE);
	let deliveryId: string | undefined;
	let text: string | undefined;
	let offset: number | undefined;
	let json = false;
	const requestIds: string[] = [];
	for (let i = 0; i < rest.length; i++) {
		const arg = rest[i];
		if (arg === "--json") {
			if (json) throw new Error(WORK_ANSWERS_USAGE);
			json = true;
		} else if ((arg === "--delivery" || arg === "--text") && action === "resolve") {
			const value = rest[++i];
			if (
				deliveryId !== undefined ||
				text !== undefined ||
				!value?.trim() ||
				(arg === "--delivery" && value.startsWith("--"))
			)
				throw new Error(WORK_ANSWERS_USAGE);
			if (arg === "--delivery") deliveryId = value;
			else text = value;
		} else if (arg === "--offset" && action === "list") {
			const value = rest[++i];
			if (offset !== undefined || !value || !/^\d+$/.test(value) || !Number.isSafeInteger(Number(value)))
				throw new Error(WORK_ANSWERS_USAGE);
			offset = Number(value);
		} else if (action === "resolve" && !arg.startsWith("--") && arg.trim()) requestIds.push(arg);
		else throw new Error(WORK_ANSWERS_USAGE);
	}
	if (
		action === "resolve" &&
		((!deliveryId && text === undefined) || requestIds.length === 0 || requestIds.length > 100)
	)
		throw new Error(WORK_ANSWERS_USAGE);
	return {
		params: {
			action,
			callerSessionId,
			...(action === "resolve" ? { requestIds } : {}),
			...(deliveryId ? { deliveryId } : {}),
			...(text === undefined ? {} : { text }),
			...(offset === undefined ? {} : { offset }),
		},
		json,
	};
}
