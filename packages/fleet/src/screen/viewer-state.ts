export interface ViewerOptions {
	call(action: string): Promise<unknown>;
	connect(): void;
	connected(): boolean;
	disconnect(): void;
	back(): void;
	say(message: string): void;
}

/** The start API reports whether the screen actually launched, not only that the call returned. */
function launched(result: unknown): boolean {
	return typeof result === "object" && result !== null && (result as { started?: unknown }).started === true;
}

/**
 * Drives the viewer's start and stop requests. Turning the screen off only
 * leaves the page once the guest confirms it; a start that lands while a stop
 * is pending connects if that stop fails. A start cancelled by a stop does not
 * mark the viewer started or connect.
 */
export function startViewer({ call, connect, connected, disconnect, back, say }: ViewerOptions) {
	let stopping = false;
	let left = false;
	let started = false;
	let stopFailed = false;

	const pending = call("screen").then(
		(result) => {
			if (!launched(result)) {
				if (!stopping && !left && !stopFailed) say("화면이 꺼졌어요.");
				return;
			}
			started = true;
			if (!stopping && !left) connect();
		},
		(error: Error) => {
			if (!stopping && !left) say(`화면을 열지 못했어요. ${error.message}`);
		},
	);

	async function stop(): Promise<void> {
		if (stopping || left) return;
		stopping = true;
		try {
			await call("screen-stop");
		} catch (error) {
			stopping = false;
			stopFailed = true;
			say(`화면을 끄지 못했어요. ${(error as Error).message}`);
			if (started && !left && !connected()) connect();
			return;
		}
		left = true;
		disconnect();
		back();
	}

	return { stop, pending };
}
