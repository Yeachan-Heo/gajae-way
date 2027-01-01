import type { Frame } from "./frames";
import { encodeFrame } from "./frames";

export interface FrameWriterSink {
	write(bytes: Uint8Array): number;
	close(): void;
}

export interface OrderedFrameWriterOptions {
	readonly maxQueuedFrames?: number;
	readonly maxQueuedBytes?: number;
}

const DEFAULT_MAX_QUEUED_FRAMES = 8_192;
const DEFAULT_MAX_QUEUED_BYTES = 32 * 1024 * 1024;

/**
 * Serializes complete protocol frames onto a byte-oriented stream.
 *
 * A socket write may accept only a prefix of a frame. The remainder is kept
 * until the transport reports that it is writable again; the next frame is
 * never attempted until the current one is fully accepted.
 */
export class OrderedFrameWriter {
	#closed = false;
	#pumping = false;
	#queue: Array<Uint8Array | undefined> = [];
	#head = 0;
	#settledPromise: Promise<void> = Promise.resolve();
	#settledResolve: (() => void) | undefined;
	#resume: (() => void) | undefined;
	#queuedFrames = 0;
	#queuedBytes = 0;
	readonly #maxQueuedFrames: number;
	readonly #maxQueuedBytes: number;

	constructor(
		private readonly sink: FrameWriterSink,
		private readonly onFailure: (error: unknown) => void = () => {},
		options: OrderedFrameWriterOptions = {},
	) {
		this.#maxQueuedFrames = options.maxQueuedFrames ?? DEFAULT_MAX_QUEUED_FRAMES;
		this.#maxQueuedBytes = options.maxQueuedBytes ?? DEFAULT_MAX_QUEUED_BYTES;
	}

	write(frame: Frame): void {
		if (this.#closed) return;
		this.writeEncoded(Buffer.from(encodeFrame(frame), "utf8"));
	}

	/** Enqueues already-encoded NDJSON frame bytes (avoids redundant serialization on broadcasts). */
	writeEncoded(bytes: Uint8Array): void {
		if (this.#closed) return;
		if (
			!Number.isInteger(this.#maxQueuedFrames) ||
			this.#maxQueuedFrames < 1 ||
			!Number.isInteger(this.#maxQueuedBytes) ||
			this.#maxQueuedBytes < 1
		)
			throw new Error("invalid frame writer queue limits");
		if (this.#queuedFrames >= this.#maxQueuedFrames || this.#queuedBytes + bytes.byteLength > this.#maxQueuedBytes) {
			this.fail(new Error("socket frame writer queue limit exceeded"));
			return;
		}
		this.#queuedFrames++;
		this.#queuedBytes += bytes.byteLength;
		this.#queue.push(bytes);
		if (!this.#pumping) {
			this.#pumping = true;
			this.#settledPromise = new Promise<void>((resolve) => {
				this.#settledResolve = resolve;
			});
			// Defer to a microtask so callers see the same async scheduling semantics as prior Promise-chained writes.
			queueMicrotask(() => {
				void this.#pump();
			});
		}
	}

	drain(): void {
		const resume = this.#resume;
		this.#resume = undefined;
		resume?.();
	}

	fail(error: unknown): void {
		if (this.#closed) return;
		this.#closed = true;
		this.#queue.length = 0;
		this.#head = 0;
		this.#queuedFrames = 0;
		this.#queuedBytes = 0;
		const resume = this.#resume;
		this.#resume = undefined;
		resume?.();
		try {
			this.onFailure(error);
		} catch {
			// A diagnostic callback must never turn a handled write failure into an
			// unhandled rejection.
		}
		try {
			this.sink.close();
		} catch {
			// The transport is already unusable; there is nothing else to do.
		}
	}

	close(): void {
		if (this.#closed) return;
		this.#closed = true;
		this.#queue.length = 0;
		this.#head = 0;
		this.#queuedFrames = 0;
		this.#queuedBytes = 0;
		const resume = this.#resume;
		this.#resume = undefined;
		resume?.();
		try {
			this.sink.close();
		} catch {
			// Closing an already closed transport is harmless.
		}
	}

	get closed(): boolean {
		return this.#closed;
	}

	async settled(): Promise<void> {
		await this.#settledPromise;
	}

	async #pump(): Promise<void> {
		try {
			while (!this.#closed && this.#head < this.#queue.length) {
				const bytes = this.#queue[this.#head];
				this.#queue[this.#head++] = undefined;
				if (this.#head > 64 && this.#head * 2 >= this.#queue.length) {
					this.#queue = this.#queue.slice(this.#head);
					this.#head = 0;
				}
				if (!bytes) continue;
				try {
					await this.#flush(bytes);
				} finally {
					if (!this.#closed) {
						this.#queuedFrames--;
						this.#queuedBytes -= bytes.byteLength;
					}
				}
			}
		} catch (error: unknown) {
			this.fail(error);
		} finally {
			if (this.#head >= this.#queue.length) {
				this.#queue.length = 0;
				this.#head = 0;
			}
			this.#pumping = false;
			const resolve = this.#settledResolve;
			this.#settledResolve = undefined;
			resolve?.();
		}
	}

	async #flush(bytes: Uint8Array): Promise<void> {
		let offset = 0;
		while (offset < bytes.byteLength && !this.#closed) {
			const written = this.sink.write(bytes.subarray(offset));
			// Bun reports a closed or reset peer as a negative errno from write()
			// (EPIPE/ECONNRESET), not as a thrown error. That is an ordinary client
			// hangup - the CLI closing its stdin after the final frame - so the
			// writer closes quietly instead of reporting corrupted transport state.
			if (Number.isInteger(written) && written < 0) {
				this.close();
				return;
			}
			if (!Number.isInteger(written) || written > bytes.byteLength - offset)
				throw new Error(`invalid socket write count: ${written}`);
			if (written > 0) offset += written;
			if (offset < bytes.byteLength) await this.#waitForDrain();
		}
	}

	async #waitForDrain(): Promise<void> {
		if (this.#closed) return;
		await new Promise<void>((resolve) => {
			this.#resume = resolve;
		});
	}
}
