export interface ViewerOptions {
	call(action: string): Promise<unknown>;
	connect(): void;
	connected(): boolean;
	disconnect(): void;
	back(): void;
	say(message: string): void;
}

/**
 * Drives the viewer's start and stop requests. Turning the screen off only
 * leaves the page once the guest confirms it; a start that lands while a stop
 * is pending connects if that stop fails.
 */
export function startViewer({ call, connect, connected, disconnect, back, say }: ViewerOptions) {
	let stopping = false;
	let left = false;
	let started = false;

	const pending = call("screen").then(
		() => {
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
